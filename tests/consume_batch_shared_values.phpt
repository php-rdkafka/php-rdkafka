--TEST--
Changing one batch message leaves the other topic names and headers intact
--SKIPIF--
<?php require __DIR__ . '/helpers/integration-tests-check.php'; ?>
--FILE--
<?php
require __DIR__ . '/helpers/integration-tests-check.php';
$conf = new RdKafka\Conf();
$conf->set('bootstrap.servers', getenv('TEST_KAFKA_BROKERS'));
$name = 'test_rdkafka_' . bin2hex(random_bytes(8));
$producer = new RdKafka\Producer($conf);
$topic = $producer->newTopic($name);
$topic->produce(0, 0, 'a');
$topic->produce(0, 0, 'b');
$topic->producev(0, 0, 'c', null, ['id' => '3']);
$producer->flush(10000);

$consumer = new RdKafka\Consumer($conf);
$input = $consumer->newTopic($name);
$input->consumeStart(0, RD_KAFKA_OFFSET_BEGINNING);
$messages = $input->consumeBatch(0, 10000, 3);
$input->consumeStop(0);
$messages[0]->topic_name[0] = 'X';
$messages[0]->headers['id'] = '1';
var_dump($messages[1]->topic_name === $name, $messages[1]->headers, $messages[2]->headers);
--EXPECT--
bool(true)
array(0) {
}
array(1) {
  ["id"]=>
  string(1) "3"
}
