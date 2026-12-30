--TEST--
Delivery report properties survive the callback and remain writable
--SKIPIF--
<?php require __DIR__ . '/helpers/integration-tests-check.php'; ?>
--FILE--
<?php
require __DIR__ . '/helpers/integration-tests-check.php';

$conf = new RdKafka\Conf();
$conf->set('bootstrap.servers', getenv('TEST_KAFKA_BROKERS'));
$conf->setDrMsgCb(function ($producer, $message) use (&$report) {
    $report = $message;
});

$producer = new RdKafka\Producer($conf);
$name = 'test_rdkafka_' . bin2hex(random_bytes(8));
$topic = $producer->newTopic($name);
$topic->produce(0, 0, "a\0b", "k\0y", 'ack');
$producer->flush(10000);

var_dump($report->err === RD_KAFKA_RESP_ERR_NO_ERROR, $report->topic_name === $name);
var_dump($report->partition, is_int($report->offset), $report->len);
var_dump($report->payload === "a\0b", $report->key === "k\0y", $report->opaque);

$copy = unserialize(serialize($report));
var_dump($copy == $report);
$report->payload[0] = 'x';
$report->opaque = null;
var_dump($copy->payload === "a\0b", $copy->opaque);
--EXPECT--
bool(true)
bool(true)
int(0)
bool(true)
int(3)
bool(true)
bool(true)
string(3) "ack"
bool(true)
bool(true)
string(3) "ack"
