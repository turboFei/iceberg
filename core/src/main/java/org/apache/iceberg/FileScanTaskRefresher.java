/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg;

import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.util.DeleteFileSet;

/**
 * Re-plans whole-file scan tasks that were planned at one snapshot as of a later snapshot of the
 * same history, using only the changes committed in between.
 *
 * <p>Given tasks planned at snapshot {@code from} and a later snapshot {@code to}, the refresher
 * reads the delete files added and removed and the data files removed by each snapshot after {@code
 * from} up to {@code to}. Data files removed in that range are dropped. The delete files of each
 * remaining data file are recomputed with {@link DeleteFileIndex} over the deletes the tasks
 * already had, minus the removed deletes, plus the added deletes. Because the tasks held every
 * delete that applied at {@code from}, this gives the same deletes as planning the data file at
 * {@code to}.
 *
 * <p>The changes of each snapshot are read once and cached, so one refresher can be shared by many
 * groups of tasks. This class is internal and may change without notice.
 */
public class FileScanTaskRefresher {
  private final Table table;
  private final Map<Long, Changes> changesBySnapshotId = Maps.newConcurrentMap();

  public FileScanTaskRefresher(Table table) {
    this.table = table;
  }

  /**
   * Returns the tasks re-planned as of {@code toSnapshotId}, or null if no task is affected by the
   * commits after {@code fromSnapshotId} or if the history between the two snapshots is not
   * available.
   *
   * <p>A task is affected when its data file was removed or a delete file that applies to it was
   * added. When {@code equalityDeletesTriggerRefresh} is false, only added position deletes and DVs
   * make a task affected, but the re-planned tasks still include every applicable delete, including
   * equality deletes.
   *
   * @param tasks whole-file tasks planned at {@code fromSnapshotId}
   * @param fromSnapshotId the snapshot the tasks were planned at
   * @param toSnapshotId a later snapshot whose ancestors include {@code fromSnapshotId}
   * @param equalityDeletesTriggerRefresh whether added equality deletes make a task affected
   * @return the re-planned tasks, without the tasks whose data file was removed, or null
   */
  public List<FileScanTask> refresh(
      List<FileScanTask> tasks,
      long fromSnapshotId,
      long toSnapshotId,
      boolean equalityDeletesTriggerRefresh) {
    if (fromSnapshotId == toSnapshotId) {
      return null;
    }

    List<Snapshot> snapshots = snapshotsAfter(fromSnapshotId, toSnapshotId);
    if (snapshots == null) {
      return null;
    }

    DeleteFileSet addedDeletes = DeleteFileSet.create();
    DeleteFileSet removedDeletes = DeleteFileSet.create();
    Set<String> removedDataFiles = Sets.newHashSet();
    for (Snapshot snapshot : snapshots) {
      Changes changes = changes(snapshot);
      addedDeletes.addAll(changes.addedDeletes);
      for (DeleteFile deleteFile : changes.removedDeletes) {
        // a delete added and removed within the range was never visible to the tasks
        if (!addedDeletes.remove(deleteFile)) {
          removedDeletes.add(deleteFile);
        }
      }

      removedDataFiles.addAll(changes.removedDataFiles);
    }

    if (!isAffected(tasks, addedDeletes, removedDataFiles, equalityDeletesTriggerRefresh)) {
      return null;
    }

    DeleteFileSet candidates = DeleteFileSet.create();
    tasks.forEach(task -> candidates.addAll(task.deletes()));
    candidates.removeAll(removedDeletes);
    candidates.addAll(addedDeletes);
    DeleteFileIndex index = index(candidates);

    List<FileScanTask> refreshed = Lists.newArrayListWithExpectedSize(tasks.size());
    for (FileScanTask task : tasks) {
      DataFile file = task.file();
      if (!removedDataFiles.contains(file.location())) {
        refreshed.add(
            new BaseFileScanTask(
                file,
                index.forDataFile(file),
                SchemaParser.toJson(task.schema()),
                PartitionSpecParser.toJson(task.spec()),
                ResidualEvaluator.unpartitioned(task.residual())));
      }
    }

    return refreshed;
  }

  private boolean isAffected(
      List<FileScanTask> tasks,
      DeleteFileSet addedDeletes,
      Set<String> removedDataFiles,
      boolean equalityDeletesTriggerRefresh) {
    for (FileScanTask task : tasks) {
      if (removedDataFiles.contains(task.file().location())) {
        return true;
      }
    }

    Iterable<DeleteFile> triggers =
        equalityDeletesTriggerRefresh
            ? addedDeletes
            : Iterables.filter(
                addedDeletes, deleteFile -> deleteFile.content() == FileContent.POSITION_DELETES);
    if (Iterables.isEmpty(triggers)) {
      return false;
    }

    DeleteFileIndex index = index(triggers);
    for (FileScanTask task : tasks) {
      if (index.forDataFile(task.file()).length > 0) {
        return true;
      }
    }

    return false;
  }

  private DeleteFileIndex index(Iterable<DeleteFile> deleteFiles) {
    return DeleteFileIndex.builderFor(deleteFiles)
        .specsById(table.specs())
        .schemasById(table.schemas())
        .build();
  }

  /** Returns the snapshots after {@code from} up to {@code to}, oldest first, or null. */
  private List<Snapshot> snapshotsAfter(long fromSnapshotId, long toSnapshotId) {
    List<Snapshot> snapshots = Lists.newArrayList();
    Long snapshotId = toSnapshotId;
    while (snapshotId != null && snapshotId != fromSnapshotId) {
      Snapshot snapshot = table.snapshot(snapshotId);
      if (snapshot == null) {
        return null;
      }

      snapshots.add(snapshot);
      snapshotId = snapshot.parentId();
    }

    if (snapshotId == null) {
      // fromSnapshotId is not an ancestor of toSnapshotId
      return null;
    }

    return Lists.reverse(snapshots);
  }

  private Changes changes(Snapshot snapshot) {
    return changesBySnapshotId.computeIfAbsent(
        snapshot.snapshotId(), id -> new Changes(snapshot, table.io()));
  }

  private static class Changes {
    private final List<DeleteFile> addedDeletes;
    private final List<DeleteFile> removedDeletes;
    private final List<String> removedDataFiles;

    Changes(Snapshot snapshot, org.apache.iceberg.io.FileIO io) {
      this.addedDeletes = Lists.newArrayList(snapshot.addedDeleteFiles(io));
      this.removedDeletes = Lists.newArrayList(snapshot.removedDeleteFiles(io));
      this.removedDataFiles = Lists.newArrayList();
      snapshot.removedDataFiles(io).forEach(file -> removedDataFiles.add(file.location()));
    }
  }
}
