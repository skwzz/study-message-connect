package com.study.messageconnect.observatory;

import com.study.messageconnect.common.topic.TopicNames;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class KafkaLagPoller {
    private static final Logger log = LoggerFactory.getLogger(KafkaLagPoller.class);
    private static final Comparator<TopicPartition> PARTITION_ORDER =
            Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition);

    private final AdminClient admin;
    private final SseBroadcaster broadcaster;
    private volatile LagSnapshot latest = new LagSnapshot(Instant.now(), List.of(), List.of());

    public KafkaLagPoller(AdminClient admin, SseBroadcaster broadcaster) {
        this.admin = admin;
        this.broadcaster = broadcaster;
    }

    @Bean(destroyMethod = "close")
    static AdminClient observatoryAdmin(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
        Properties properties = new Properties();
        properties.setProperty(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.setProperty(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "3000");
        properties.setProperty(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "2500");
        return AdminClient.create(properties);
    }

    public LagSnapshot latest() {
        return latest;
    }

    @Scheduled(fixedDelay = 1000)
    public void poll() {
        try {
            LagSnapshot snapshot = fetch();
            latest = snapshot;
            broadcaster.broadcast(SseBroadcaster.Event.LAG_SNAPSHOT, snapshot);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException failure) {
            log.debug("Could not refresh Kafka lag snapshot", failure.getCause());
        }
    }

    private LagSnapshot fetch() throws ExecutionException, InterruptedException {
        var groupListings = admin.listConsumerGroups().valid();
        Set<String> existingTopics = admin.listTopics().names().get();
        var observedTopics = TopicNames.ALL_OBSERVED_TOPICS.stream().filter(existingTopics::contains).toList();
        var descriptions = admin.describeTopics(observedTopics).allTopicNames().get();
        Map<TopicPartition, OffsetSpec> latestOffsets = new TreeMap<>(PARTITION_ORDER);
        for (var entry : descriptions.entrySet()) {
            for (var partition : entry.getValue().partitions()) {
                latestOffsets.put(new TopicPartition(entry.getKey(), partition.partition()), OffsetSpec.latest());
            }
        }
        var endOffsets = admin.listOffsets(latestOffsets).all().get();
        var earliestOffsets = latestOffsets.keySet().stream()
                .collect(Collectors.toMap(partition -> partition, partition -> OffsetSpec.earliest()));
        var startOffsets = admin.listOffsets(earliestOffsets).all().get();
        List<LagSnapshot.TopicOffsets> topics = observedTopics.stream().map(topic ->
                new LagSnapshot.TopicOffsets(topic, latestOffsets.keySet().stream()
                        .filter(partition -> partition.topic().equals(topic))
                        .map(partition -> new LagSnapshot.PartitionOffset(partition.partition(),
                                endOffsets.get(partition).offset())).toList())).toList();

        var groupIds = groupListings.get().stream().map(ConsumerGroupListing::groupId).sorted().toList();
        if (groupIds.isEmpty()) {
            return new LagSnapshot(Instant.now(), topics, List.of());
        }
        var groupDescriptions = admin.describeConsumerGroups(groupIds).describedGroups();
        var requests = groupIds.stream().collect(Collectors.toMap(id -> id, id -> new ListConsumerGroupOffsetsSpec()));
        var offsets = admin.listConsumerGroupOffsets(requests);
        var groups = new ArrayList<LagSnapshot.GroupLag>();
        for (String groupId : groupIds) {
            try {
                var description = groupDescriptions.get(groupId).get();
                var committed = offsets.partitionsToOffsetAndMetadata(groupId).get();
                groups.add(groupLag(description, committed, startOffsets, endOffsets));
            } catch (ExecutionException failure) {
                log.debug("Could not refresh consumer group {}", groupId, failure.getCause());
            }
        }
        return new LagSnapshot(Instant.now(), topics, List.copyOf(groups));
    }

    private LagSnapshot.GroupLag groupLag(
            ConsumerGroupDescription group, Map<TopicPartition, OffsetAndMetadata> committed,
            Map<TopicPartition, ListOffsetsResultInfo> startOffsets,
            Map<TopicPartition, ListOffsetsResultInfo> endOffsets) {
        Set<TopicPartition> partitions = new TreeSet<>(PARTITION_ORDER);
        partitions.addAll(committed.keySet());
        var members = group.members().stream().map(member -> {
            var assigned = member.assignment().topicPartitions().stream().sorted(PARTITION_ORDER).toList();
            partitions.addAll(assigned);
            return new LagSnapshot.Member(member.consumerId(), member.host(),
                    assigned.stream().map(TopicPartition::toString).toList());
        }).toList();

        var lags = partitions.stream().filter(endOffsets::containsKey).map(partition -> {
            OffsetAndMetadata offset = committed.get(partition);
            long start = startOffsets.get(partition).offset();
            long end = endOffsets.get(partition).offset();
            long position = offset == null ? start : Math.max(start, offset.offset());
            return new LagSnapshot.PartitionLag(partition.topic(), partition.partition(),
                    offset == null ? -1 : offset.offset(), end, Math.max(0, end - position));
        }).toList();
        return new LagSnapshot.GroupLag(group.groupId(), group.state().name(),
                lags.stream().mapToLong(LagSnapshot.PartitionLag::lag).sum(), members, lags);
    }
}
