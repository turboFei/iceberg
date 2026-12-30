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

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.junit.jupiter.api.Test;

public class TestFileScanTaskRefresher extends TestBase {

  protected static List<Object> parameters() {
    return Lists.newArrayList(TestHelpers.V2_AND_V3);
  }

  @Test
  public void testRefreshMatchesPlanningAtTheLaterSnapshot() {
    // planned state: FILE_A and FILE_A2 in bucket 0, FILE_B in bucket 1, each with a delete
    table.newFastAppend().appendFile(FILE_A).appendFile(FILE_A2).appendFile(FILE_B).commit();
    DeleteFile fileADeletes = newDeletes(FILE_A);
    table.newRowDelta().addDeletes(fileADeletes).addDeletes(newDeletes(FILE_B)).commit();
    long from = table.currentSnapshot().snapshotId();
    List<FileScanTask> tasks = planFiles(from);

    // a newer delete for FILE_A; on v3 it replaces the DV FILE_A already had
    RowDelta newFileADeletes =
        table.newRowDelta().addDeletes(newDeletes(FILE_A)).validateFromSnapshot(from);
    if (formatVersion >= 3) {
      newFileADeletes.removeDeletes(fileADeletes);
    }

    newFileADeletes.commit();

    // an equality delete for bucket 0
    table.newRowDelta().addDeletes(equalityDeletes("data_bucket=0")).commit();

    // a delete for FILE_A2 that is added and removed again after the planned snapshot
    DeleteFile transientDeletes = newDeletes(FILE_A2);
    table.newRowDelta().addDeletes(transientDeletes).commit();
    table.newRowDelta().removeDeletes(transientDeletes).commit();

    // FILE_B is removed
    table.newDelete().deleteFile(FILE_B).commit();

    long to = table.currentSnapshot().snapshotId();
    List<FileScanTask> refreshed = new FileScanTaskRefresher(table).refresh(tasks, from, to, true);

    assertThat(refreshed).isNotNull();
    assertThat(deletesByDataFile(refreshed)).isEqualTo(deletesByDataFile(planFiles(to)));
    assertThat(deletesByDataFile(refreshed)).doesNotContainKey(FILE_B.location());
  }

  @Test
  public void testEqualityDeletesAreAppliedWhenAPositionDeleteTriggersRefresh() {
    table.newFastAppend().appendFile(FILE_A).commit();
    long from = table.currentSnapshot().snapshotId();
    List<FileScanTask> tasks = planFiles(from);

    DeleteFile equalityDeletes = equalityDeletes("data_bucket=0");
    table.newRowDelta().addDeletes(equalityDeletes).commit();
    FileScanTaskRefresher refresher = new FileScanTaskRefresher(table);
    long afterEqualityDeletes = table.currentSnapshot().snapshotId();

    // an equality delete alone does not trigger a refresh when only position deletes conflict
    assertThat(refresher.refresh(tasks, from, afterEqualityDeletes, false)).isNull();

    // once a position delete triggers the refresh, the equality delete must be in the new task
    table.newRowDelta().addDeletes(newDeletes(FILE_A)).commit();
    long to = table.currentSnapshot().snapshotId();
    List<FileScanTask> refreshed = refresher.refresh(tasks, from, to, false);

    assertThat(refreshed).isNotNull();
    assertThat(deletesByDataFile(refreshed)).isEqualTo(deletesByDataFile(planFiles(to)));
    assertThat(deletesByDataFile(refreshed).get(FILE_A.location()))
        .contains(identity(equalityDeletes));
  }

  @Test
  public void testUnaffectedTasksAreNotRefreshed() {
    table.newFastAppend().appendFile(FILE_A).appendFile(FILE_B).commit();
    long from = table.currentSnapshot().snapshotId();
    List<FileScanTask> bucket0Tasks =
        planFiles(from).stream()
            .filter(task -> task.file().location().equals(FILE_A.location()))
            .collect(Collectors.toList());

    // changes to another partition and another data file only
    table.newRowDelta().addDeletes(newDeletes(FILE_B)).commit();
    table.newRowDelta().addDeletes(equalityDeletes("data_bucket=1")).commit();
    table.newFastAppend().appendFile(FILE_C).commit();
    long to = table.currentSnapshot().snapshotId();

    assertThat(new FileScanTaskRefresher(table).refresh(bucket0Tasks, from, to, true)).isNull();
  }

  @Test
  public void testNoRefreshWhenFromIsNotAnAncestor() {
    table.newFastAppend().appendFile(FILE_A).commit();
    long first = table.currentSnapshot().snapshotId();
    table.newFastAppend().appendFile(FILE_B).commit();
    long second = table.currentSnapshot().snapshotId();
    List<FileScanTask> tasks = planFiles(second);

    // the later snapshot is not a descendant of the planned one
    assertThat(new FileScanTaskRefresher(table).refresh(tasks, second, first, true)).isNull();
  }

  private List<FileScanTask> planFiles(long snapshotId) {
    return Lists.newArrayList(table.newScan().useSnapshot(snapshotId).planFiles());
  }

  private DeleteFile equalityDeletes(String partitionPath) {
    return FileMetadata.deleteFileBuilder(table.spec())
        .ofEqualityDeletes(table.schema().findField("id").fieldId())
        .withPath("/path/to/eq-deletes-" + partitionPath + "-" + System.nanoTime() + ".parquet")
        .withFileSizeInBytes(10)
        .withPartitionPath(partitionPath)
        .withRecordCount(1)
        .build();
  }

  private static Map<String, Set<String>> deletesByDataFile(List<FileScanTask> tasks) {
    Map<String, Set<String>> result = Maps.newHashMap();
    for (FileScanTask task : tasks) {
      result.put(
          task.file().location(),
          task.deletes().stream()
              .map(TestFileScanTaskRefresher::identity)
              .collect(Collectors.toSet()));
    }

    return result;
  }

  private static String identity(DeleteFile deleteFile) {
    return deleteFile.location() + "@" + deleteFile.contentOffset();
  }
}
