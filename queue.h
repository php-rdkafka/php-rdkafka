/*
  +----------------------------------------------------------------------+
  | php-rdkafka                                                          |
  +----------------------------------------------------------------------+
  | Copyright (c) 2016 Arnaud Le Blanc                                   |
  +----------------------------------------------------------------------+
  | This source file is subject to version 3.01 of the PHP license,      |
  | that is bundled with this package in the file LICENSE, and is        |
  | available through the world-wide-web at the following url:           |
  | http://www.php.net/license/3_01.txt                                  |
  | If you did not receive a copy of the PHP license and are unable to   |
  | obtain it through the world-wide-web, please send a note to          |
  | license@php.net so we can mail you a copy immediately.               |
  +----------------------------------------------------------------------+
  | Author: Arnaud Le Blanc <arnaud.lb@gmail.com>                        |
  +----------------------------------------------------------------------+
*/

/* A queue from newQueue() either receives a legacy topic's messages, read with
 * consume(), or admin results, read with poll(). Each reader aborts or drops
 * the other kind. */
typedef enum {
    KAFKA_QUEUE_UNASSIGNED = 0,
    KAFKA_QUEUE_MESSAGES,
    KAFKA_QUEUE_ADMIN_RESULTS
} kafka_queue_use;

typedef struct _kafka_queue_object {
    rd_kafka_queue_t    *rkqu;
    kafka_queue_use     use;
    zval               zrk;
    zend_object         std;
} kafka_queue_object;

void kafka_queue_minit(INIT_FUNC_ARGS);
kafka_queue_object * get_kafka_queue_object(zval *zrkqu);

extern zend_class_entry * ce_kafka_queue;
