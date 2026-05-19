Topic: sensor-events	TopicId: 83rijnt-SJOcQO0EA0xJ1A	PartitionCount: 3	ReplicationFactor: 3	Configs: min.insync.replicas=2
	Topic: sensor-events	Partition: 0	Leader: 3	Replicas: 3,1,2	Isr: 3,1,2
	Topic: sensor-events	Partition: 1	Leader: 1	Replicas: 1,2,3	Isr: 1,2,3
	Topic: sensor-events	Partition: 2	Leader: 2	Replicas: 2,3,1	Isr: 2,3,1
=== Before stopping broker2 ===
=== After stopping broker2 ===
Topic: sensor-events	TopicId: 83rijnt-SJOcQO0EA0xJ1A	PartitionCount: 3	ReplicationFactor: 3	Configs: min.insync.replicas=2
	Topic: sensor-events	Partition: 0	Leader: 3	Replicas: 3,1,2	Isr: 3,1
	Topic: sensor-events	Partition: 1	Leader: 1	Replicas: 1,2,3	Isr: 1,3
	Topic: sensor-events	Partition: 2	Leader: 3	Replicas: 2,3,1	Isr: 3,1



Full scan time: 0.128s
Filtered time: 0.131s
