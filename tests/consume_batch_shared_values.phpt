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
$headers = [
    ['id' => '3', 'trace' => 'abc'],
    ['id' => '4', 'trace' => "a\0b"],
    ['trace' => 'xyz', 'id' => '5'],
    ['ID' => '6', 'trace' => '', 'extra' => 'value'],
];
foreach ($headers as $map) {
    $topic->producev(0, 0, 'event', null, $map);
}
$producer->flush(10000);

$consumer = new RdKafka\Consumer($conf);
$input = $consumer->newTopic($name);
$input->consumeStart(0, RD_KAFKA_OFFSET_BEGINNING);
$messages = $input->consumeBatch(0, 10000, 2 + count($headers));
$input->consumeStop(0);
$messages[0]->topic_name[0] = 'X';
$messages[0]->headers['id'] = '1';
var_dump($messages[1]->topic_name === $name, $messages[1]->headers);
var_dump($messages[2]->headers === $headers[0]);
$messages[2]->headers['id'] = 'changed';
unset($messages[2]);
foreach ([3, 4, 5] as $i) {
    var_dump($messages[$i]->headers === $headers[$i - 2]);
}
--EXPECT--
bool(true)
array(0) {
}
bool(true)
bool(true)
bool(true)
bool(true)
