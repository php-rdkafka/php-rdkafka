--TEST--
TopicPartition retains its topic name independently of inputs and getter results
--SKIPIF--
<?php
if (!extension_loaded('rdkafka')) die('skip rdkafka extension not loaded');
--FILE--
<?php
$name = implode('-', ['order', 'events']);
$first = new RdKafka\TopicPartition($name, 0);
$second = new RdKafka\TopicPartition('other', 1);
$second->setTopic($name);

$name[0] = 'X';
$copy = $first->getTopic();
$copy[0] = 'Y';
var_dump($first->getTopic(), $second->getTopic());

$saved = $first->getTopic();
$first->setTopic("new\0suffix");
unset($second);
var_dump($first->getTopic(), $saved);

$first->__construct("other\0suffix", 2);
var_dump($first->getTopic());
--EXPECT--
string(12) "order-events"
string(12) "order-events"
string(3) "new"
string(12) "order-events"
string(5) "other"
