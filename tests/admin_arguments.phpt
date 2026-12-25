--TEST--
Admin arguments accept references, reject null bytes, and handle repeated construction
--FILE--
<?php

function expectException(callable $callback): void
{
    try {
        $callback();
        echo "No exception\n";
    } catch (Throwable $e) {
        echo get_class($e), ': ', $e->getMessage(), "\n";
    }
}

$conf = new RdKafka\Conf();
$conf->set('log_level', '0');
$producer = new RdKafka\Producer($conf);
$queue = $producer->newQueue();

echo "References\n";
$newTopic = new RdKafka\Admin\NewTopic('admin-arguments', 1, -1);
$deleteTopic = new RdKafka\Admin\DeleteTopic('admin-arguments');
$newPartitions = new RdKafka\Admin\NewPartitions('admin-arguments', 2);
$brokerId = 1;

$newTopic->setReplicaAssignment(0, [&$brokerId]);
$newPartitions->setReplicaAssignment(0, [&$brokerId]);

// Without a broker the requests time out, which still delivers their results
foreach ([RD_KAFKA_ADMIN_OP_CREATETOPICS, RD_KAFKA_ADMIN_OP_DELETETOPICS, RD_KAFKA_ADMIN_OP_CREATEPARTITIONS] as $api) {
    $options[$api] = $producer->newAdminOptions($api);
    $options[$api]->setRequestTimeout(100);
}
$producer->createTopics([&$newTopic], $queue, $options[RD_KAFKA_ADMIN_OP_CREATETOPICS]);
$producer->deleteTopics([&$deleteTopic], $queue, $options[RD_KAFKA_ADMIN_OP_DELETETOPICS]);
$producer->createPartitions([&$newPartitions], $queue, $options[RD_KAFKA_ADMIN_OP_CREATEPARTITIONS]);

$names = [];
for ($i = 0; $i < 3; $i++) {
    $names[] = $queue->poll(5000)->getName();
}
sort($names);
echo implode("\n", $names), "\n";

echo "Null bytes\n";
expectException(fn () => new RdKafka\Admin\NewTopic("admin-arguments\0suffix", 1, 1));
expectException(fn () => new RdKafka\Admin\DeleteTopic("admin-arguments\0suffix"));
expectException(fn () => new RdKafka\Admin\NewPartitions("admin-arguments\0suffix", 2));
$newTopic = new RdKafka\Admin\NewTopic('admin-arguments', 1, 1);
expectException(fn () => $newTopic->setConfig("cleanup.policy\0suffix", 'compact'));
expectException(fn () => $newTopic->setConfig('cleanup.policy', "compact\0suffix"));

echo "Repeated construction\n";
$reusedNewTopic = new RdKafka\Admin\NewTopic('first', 1, 1);
$reusedNewTopic->__construct('second', 2, 1);
$reusedNewTopic->setConfig('cleanup.policy', 'compact');

$reusedDeleteTopic = new RdKafka\Admin\DeleteTopic('first');
$reusedDeleteTopic->__construct('second');

$reusedNewPartitions = new RdKafka\Admin\NewPartitions('first', 2);
expectException(fn () => $reusedNewPartitions->__construct('second', -1));
$reusedNewPartitions->__construct('second', 3);
$reusedNewPartitions->setReplicaAssignment(0, [1]);
echo "OK\n";

?>
--EXPECT--
References
CreatePartitionsResult
CreateTopicsResult
DeleteTopicsResult
Null bytes
ValueError: RdKafka\Admin\NewTopic::__construct(): Argument #1 ($topic) must not contain any null bytes
ValueError: RdKafka\Admin\DeleteTopic::__construct(): Argument #1 ($topic) must not contain any null bytes
ValueError: RdKafka\Admin\NewPartitions::__construct(): Argument #1 ($topic) must not contain any null bytes
ValueError: RdKafka\Admin\NewTopic::setConfig(): Argument #1 ($name) must not contain any null bytes
ValueError: RdKafka\Admin\NewTopic::setConfig(): Argument #2 ($value) must not contain any null bytes
Repeated construction
RdKafka\Exception: new_total_count must not be negative
OK
