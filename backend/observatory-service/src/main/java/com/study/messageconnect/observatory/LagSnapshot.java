package com.study.messageconnect.observatory;

import java.time.Instant;
import java.util.List;

public record LagSnapshot(Instant timestamp, List<TopicOffsets> topics, List<GroupLag> groups) {
    public record TopicOffsets(String topic, List<PartitionOffset> partitions) {}
    public record PartitionOffset(int partition, long endOffset) {}
    public record GroupLag(String groupId, String state, long totalLag, List<Member> members,
                           List<PartitionLag> partitionLags) {}
    public record Member(String memberId, String host, List<String> assignedPartitions) {}
    public record PartitionLag(String topic, int partition, long committedOffset, long endOffset, long lag) {}
}
