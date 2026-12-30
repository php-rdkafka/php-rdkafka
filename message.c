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

#ifdef HAVE_CONFIG_H
#include "config.h"
#endif

#include "php.h"
#include "php_rdkafka.h"
#include "php_rdkafka_priv.h"
#include "librdkafka/rdkafka.h"
#include "ext/spl/spl_iterators.h"
#include "Zend/zend_interfaces.h"
#include "Zend/zend_exceptions.h"
#include "topic.h"
#include "message.h"
#include "message_arginfo.h"

static struct {
    uint32_t err, partition, timestamp, payload, len, key, offset, opaque;
} message_offsets;

static uint32_t message_property_offset(zend_class_entry *ce, const char *name, size_t len)
{
    zend_property_info *info = zend_hash_str_find_ptr(&ce->properties_info, name, len);
    return info->offset;
}

/* Only used on a fresh RdKafka\Message with null or uninitialized defaults. */
static zend_always_inline zval *message_property(zend_object *object, uint32_t offset)
{
    zval *property = OBJ_PROP(object, offset);
    ZEND_ASSERT(Z_TYPE_P(property) == IS_UNDEF || Z_TYPE_P(property) == IS_NULL);
    Z_PROP_FLAG_P(property) = 0;
    return property;
}

zend_class_entry * ce_kafka_message;

void kafka_message_new(zval *return_value, const rd_kafka_message_t *message, zend_string *msg_opaque)
{
    object_init_ex(return_value, ce_kafka_message);

    rd_kafka_timestamp_type_t tstype;
    int64_t timestamp;

    timestamp = rd_kafka_message_timestamp(message, &tstype);

    zval headers_array;
    rd_kafka_headers_t *message_headers = NULL;
    rd_kafka_resp_err_t header_response;
    const char *header_name = NULL;
    const void *header_value = NULL;
    size_t header_size = 0;
    size_t i;
    zend_object *object = Z_OBJ_P(return_value);

    ZVAL_LONG(message_property(object, message_offsets.err), message->err);

    if (message->rkt) {
        zend_update_property_string(NULL, Z_OBJ_P(return_value), ZEND_STRL("topic_name"), rd_kafka_topic_name(message->rkt));
    }
    ZVAL_LONG(message_property(object, message_offsets.partition), message->partition);
    if (message->payload) {
        ZVAL_LONG(message_property(object, message_offsets.timestamp), timestamp);
        ZVAL_STRINGL(message_property(object, message_offsets.payload), message->payload, message->len);
        ZVAL_LONG(message_property(object, message_offsets.len), message->len);
    }
    if (message->key) {
        ZVAL_STRINGL(message_property(object, message_offsets.key), message->key, message->key_len);
    }
    ZVAL_LONG(message_property(object, message_offsets.offset), message->offset);

    array_init(&headers_array);
    if (message->err == RD_KAFKA_RESP_ERR_NO_ERROR) {
        rd_kafka_message_headers(message, &message_headers);
        if (message_headers != NULL) {
            for (i = 0; i < rd_kafka_header_cnt(message_headers); i++) {
                header_response = rd_kafka_header_get_all(message_headers, i, &header_name, &header_value, &header_size);
                if (header_response != RD_KAFKA_RESP_ERR_NO_ERROR) {
                    break;
                }
                add_assoc_stringl(&headers_array, header_name, (const char*)header_value, header_size);
            }
        }
    }
    zend_update_property(NULL, Z_OBJ_P(return_value), ZEND_STRL("headers"), &headers_array);
    zval_ptr_dtor(&headers_array);

    if (msg_opaque != NULL) {
        ZVAL_STR_COPY(message_property(object, message_offsets.opaque), msg_opaque);
    }
}

void kafka_message_list_to_array(zval *return_value, rd_kafka_message_t **messages, long size) /* {{{ */
{
    rd_kafka_message_t *msg;
    zval zmsg;
    int i;

    array_init_size(return_value, size);

    for (i = 0; i < size; i++) {
        msg = messages[i];
        ZVAL_NULL(&zmsg);
        kafka_message_new(&zmsg, msg, NULL);
        add_next_index_zval(return_value, &zmsg);
    }
} /* }}} */

/* {{{ proto string RdKafka\Message::errstr()
 *  Returns the error string for an errored KrKafka\Message or NULL if there was no error.
 */
PHP_METHOD(RdKafka_Message, errstr)
{
    zval zerr;
    zval zpayload;
    const char *errstr;

    if (zend_parse_parameters(ZEND_NUM_ARGS(), "") == FAILURE) {
        return;
    }

    rdkafka_read_property(NULL, Z_OBJ_P(getThis()), ZEND_STRL("err"), 0, &zerr);

    if (Z_TYPE(zerr) != IS_LONG) {
        zval_ptr_dtor(&zerr);
        return;
    }

    errstr = rd_kafka_err2str(Z_LVAL(zerr));

    if (errstr) {
        RETURN_STRING(errstr);
    }

    rdkafka_read_property(NULL, Z_OBJ_P(getThis()), ZEND_STRL("payload"), 0, &zpayload);

    if (Z_TYPE(zpayload) == IS_STRING) {
        RETURN_COPY_VALUE(&zpayload);
    }

    zval_ptr_dtor(&zpayload);
}
/* }}} */

void kafka_message_minit(INIT_FUNC_ARGS) { /* {{{ */
    ce_kafka_message = register_class_RdKafka_Message();

#define CACHE_OFFSET(name) message_offsets.name = message_property_offset(ce_kafka_message, ZEND_STRL(#name))
    CACHE_OFFSET(err);
    CACHE_OFFSET(partition);
    CACHE_OFFSET(timestamp);
    CACHE_OFFSET(payload);
    CACHE_OFFSET(len);
    CACHE_OFFSET(key);
    CACHE_OFFSET(offset);
    CACHE_OFFSET(opaque);
#undef CACHE_OFFSET
} /* }}} */
