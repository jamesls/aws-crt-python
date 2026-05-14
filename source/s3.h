#ifndef AWS_CRT_PYTHON_S3_H
#define AWS_CRT_PYTHON_S3_H
/**
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0.
 */

#include "module.h"

#include <aws/common/linked_list.h>

PyObject *aws_py_s3_get_ec2_instance_type(PyObject *self, PyObject *args);
PyObject *aws_py_s3_is_crt_s3_optimized_for_system(PyObject *self, PyObject *args);
PyObject *aws_py_s3_get_recommended_throughput_target_gbps(PyObject *self, PyObject *args);
PyObject *aws_py_s3_get_optimized_platforms(PyObject *self, PyObject *args);

PyObject *aws_py_s3_client_new(PyObject *self, PyObject *args);
PyObject *aws_py_s3_client_make_meta_request(PyObject *self, PyObject *args);

PyObject *aws_py_s3_meta_request_cancel(PyObject *self, PyObject *args);

PyObject *aws_py_s3_cross_process_lock_new(PyObject *self, PyObject *args);
PyObject *aws_py_s3_cross_process_lock_acquire(PyObject *self, PyObject *args);
PyObject *aws_py_s3_cross_process_lock_release(PyObject *self, PyObject *args);

struct s3_client_binding;
struct s3_finish_callback_dispatcher;
struct s3_finish_dispatcher_event {
    struct aws_linked_list_node node;
    void (*dispatch)(struct s3_finish_dispatcher_event *event);
    void (*clean_up)(struct s3_finish_dispatcher_event *event);
    uint64_t enqueue_time_ns;
};

struct s3_client_binding {
    struct aws_s3_client *native;

    /* Shutdown callback, reference cleared after invoking callback */
    PyObject *on_shutdown;
    /* Reference to python object that reference to other related python object to keep it alive */
    PyObject *py_core;

    bool use_done_callback_dispatcher;
    struct s3_finish_callback_dispatcher *finish_dispatcher;
};

struct aws_s3_client *aws_py_get_s3_client(PyObject *s3_client);
struct s3_client_binding *aws_py_get_s3_client_binding(PyObject *s3_client);
struct aws_s3_meta_request *aws_py_get_s3_meta_request(PyObject *s3_client);

int aws_py_s3_client_ensure_finish_dispatcher(struct s3_client_binding *client);
struct s3_finish_callback_dispatcher *aws_py_s3_finish_dispatcher_acquire_request_ref(struct s3_client_binding *client);
void aws_py_s3_finish_dispatcher_release_request_ref(struct s3_finish_callback_dispatcher *dispatcher);
void aws_py_s3_finish_dispatcher_enqueue(
    struct s3_finish_callback_dispatcher *dispatcher,
    struct s3_finish_dispatcher_event *event);
void aws_py_s3_finish_dispatcher_record_fallback(struct s3_finish_callback_dispatcher *dispatcher);
void aws_py_s3_finish_dispatcher_close_and_join(struct s3_client_binding *client);

#endif /* AWS_CRT_PYTHON_S3_H */
