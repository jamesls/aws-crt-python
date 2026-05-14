/**
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0.
 */
#include "s3.h"

#include "auth.h"
#include "http.h"
#include "io.h"
#include <errno.h>

#include <aws/common/clock.h>
#include <aws/common/condition_variable.h>
#include <aws/common/file.h>
#include <aws/common/mutex.h>
#include <aws/common/ref_count.h>
#include <aws/http/request_response.h>
#include <aws/io/file_utils.h>
#include <aws/io/stream.h>
#include <aws/s3/s3_client.h>

static const char *s_capsule_name_s3_meta_request = "aws_s3_meta_request";

enum s3_finish_delivery_mode {
    S3_FINISH_DELIVERY_INLINE,
    S3_FINISH_DELIVERY_DISPATCHED,
};

struct s3_meta_request_binding {
    struct aws_ref_count ref_count;
    struct aws_s3_meta_request *native;

    /* Reference to python object that reference to other related python object to keep it alive */
    PyObject *py_core;

    /* Batch up the transferred size in one sec. */
    uint64_t size_transferred;
    /* The time stamp when the progress reported */
    uint64_t last_sampled_time;
    bool progress_finishing;
    size_t active_progress_callbacks;
    struct aws_mutex progress_lock;
    struct aws_condition_variable progress_signal;
    bool progress_lock_initialized;
    bool progress_signal_initialized;

    enum s3_finish_delivery_mode finish_delivery_mode;
    struct s3_finish_callback_dispatcher *dispatcher;
    bool dispatcher_request_ref_held;
    struct s3_finish_dispatcher_event shutdown_event;
};

struct aws_s3_meta_request *aws_py_get_s3_meta_request(PyObject *meta_request) {
    AWS_PY_RETURN_NATIVE_FROM_BINDING(
        meta_request, s_capsule_name_s3_meta_request, "S3Request", s3_meta_request_binding);
}

static void s_s3_request_shutdown_event_dispatch(struct s3_finish_dispatcher_event *event);
static void s_s3_request_shutdown_event_clean_up(struct s3_finish_dispatcher_event *event);

static struct s3_meta_request_binding *s_binding_acquire(struct s3_meta_request_binding *meta_request) {

    return aws_ref_count_acquire(&meta_request->ref_count);
}

static void s_binding_destroy(void *user_data) {
    struct s3_meta_request_binding *meta_request = user_data;

    if (meta_request->progress_signal_initialized) {
        aws_condition_variable_clean_up(&meta_request->progress_signal);
    }
    if (meta_request->progress_lock_initialized) {
        aws_mutex_clean_up(&meta_request->progress_lock);
    }
    if (meta_request->dispatcher_request_ref_held) {
        aws_py_s3_finish_dispatcher_release_request_ref(meta_request->dispatcher);
        meta_request->dispatcher_request_ref_held = false;
    }
    if (meta_request->py_core) {
        PyGILState_STATE state;
        if (aws_py_gilstate_ensure(&state) == AWS_OP_SUCCESS) {
            Py_DECREF(meta_request->py_core);
            PyGILState_Release(state);
        }
        meta_request->py_core = NULL;
    }
    aws_mem_release(aws_py_get_allocator(), meta_request);
}

static void s_binding_release(struct s3_meta_request_binding *meta_request) {
    aws_ref_count_release(&meta_request->ref_count);
}

static PyObject *s_get_py_headers(const struct aws_http_headers *headers) {
    size_t num_headers = aws_http_headers_count(headers);
    PyObject *header_list = PyList_New(num_headers);
    if (!header_list) {
        return NULL;
    }
    for (size_t i = 0; i < num_headers; i++) {
        struct aws_http_header header;
        AWS_ZERO_STRUCT(header);
        aws_http_headers_get_index(headers, i, &header);
        const char *name_str = (const char *)header.name.ptr;
        size_t name_len = header.name.len;
        const char *value_str = (const char *)header.value.ptr;
        size_t value_len = header.value.len;
        PyObject *tuple = Py_BuildValue("(s#s#)", name_str, name_len, value_str, value_len);
        if (!tuple) {
            goto error;
        }
        PyList_SetItem(header_list, i, tuple); /* steals reference to tuple */
    }
    return header_list;
error:
    Py_XDECREF(header_list);
    return NULL;
}

struct s3_finish_event {
    struct s3_finish_dispatcher_event base;
    struct s3_meta_request_binding *request_binding;
    int error_code;
    int response_status;
    struct aws_http_headers *error_response_headers;
    struct aws_byte_buf error_response_body;
    struct aws_string *error_response_operation_name;
    bool did_validate;
    enum aws_s3_checksum_algorithm validation_algorithm;
    uint64_t final_progress;
};

static bool s_no_active_progress_callbacks(void *user_data) {
    struct s3_meta_request_binding *request_binding = user_data;
    return request_binding->active_progress_callbacks == 0;
}

static uint64_t s_snapshot_final_progress(struct s3_meta_request_binding *request_binding, int error_code) {

    uint64_t final_progress = 0;
    aws_mutex_lock(&request_binding->progress_lock);
    request_binding->progress_finishing = true;
    if (error_code == 0) {
        final_progress = request_binding->size_transferred;
    }
    request_binding->size_transferred = 0;
    aws_condition_variable_notify_all(&request_binding->progress_signal);
    aws_mutex_unlock(&request_binding->progress_lock);
    return final_progress;
}

static void s_wait_for_active_progress_callbacks(struct s3_meta_request_binding *request_binding) {

    aws_mutex_lock(&request_binding->progress_lock);
    aws_condition_variable_wait_pred(
        &request_binding->progress_signal,
        &request_binding->progress_lock,
        s_no_active_progress_callbacks,
        request_binding);
    aws_mutex_unlock(&request_binding->progress_lock);
}

static void s_call_py_on_finish(
    struct s3_meta_request_binding *request_binding,
    int error_code,
    int response_status,
    const struct aws_http_headers *error_response_headers,
    const struct aws_byte_buf *error_response_body,
    const char *error_response_operation_name,
    bool did_validate,
    enum aws_s3_checksum_algorithm validation_algorithm,
    uint64_t final_progress) {

    s_wait_for_active_progress_callbacks(request_binding);

    PyGILState_STATE state;
    if (aws_py_gilstate_ensure(&state)) {
        return; /* Python has shut down. Nothing matters anymore, but don't crash */
    }

    PyObject *header_list = NULL;
    PyObject *result = NULL;

    if (final_progress && (error_code == 0)) {
        result = PyObject_CallMethod(request_binding->py_core, "_on_progress", "(K)", final_progress);
        if (!result) {
            PyErr_WriteUnraisable(request_binding->py_core);
            /* We MUST keep going and invoke the final callback */
        } else {
            Py_DECREF(result);
        }
    }

    if (error_response_headers) {
        header_list = s_get_py_headers(error_response_headers);
        if (!header_list) {
            PyErr_WriteUnraisable(request_binding->py_core);
            /* We MUST keep going and invoke the final callback. These headers were optional anyway. */
        }
    }

    result = PyObject_CallMethod(
        request_binding->py_core,
        "_on_finish",
        "(iiOy#sOi)",
        error_code,
        response_status,
        header_list ? header_list : Py_None,
        error_response_body ? (const char *)error_response_body->buffer : NULL,
        error_response_body ? (Py_ssize_t)error_response_body->len : 0,
        error_response_operation_name,
        did_validate ? Py_True : Py_False,
        (int)validation_algorithm);

    if (result) {
        Py_DECREF(result);
    } else {
        /* Callback might fail during application shutdown */
        PyErr_WriteUnraisable(request_binding->py_core);
    }

    Py_XDECREF(header_list);
    PyGILState_Release(state);
}

static void s_finish_event_clean_up(struct s3_finish_event *event) {
    if (event->error_response_headers) {
        aws_http_headers_release(event->error_response_headers);
    }
    aws_byte_buf_clean_up(&event->error_response_body);
    aws_string_destroy(event->error_response_operation_name);
    if (event->request_binding) {
        s_binding_release(event->request_binding);
    }
    aws_mem_release(aws_py_get_allocator(), event);
}

static void s_finish_event_dispatch(struct s3_finish_dispatcher_event *base_event) {

    struct s3_finish_event *event = AWS_CONTAINER_OF(base_event, struct s3_finish_event, base);
    s_call_py_on_finish(
        event->request_binding,
        event->error_code,
        event->response_status,
        event->error_response_headers,
        &event->error_response_body,
        event->error_response_operation_name ? aws_string_c_str(event->error_response_operation_name) : NULL,
        event->did_validate,
        event->validation_algorithm,
        event->final_progress);
    s_finish_event_clean_up(event);
}

static void s_finish_event_base_clean_up(struct s3_finish_dispatcher_event *base_event) {

    struct s3_finish_event *event = AWS_CONTAINER_OF(base_event, struct s3_finish_event, base);
    s_finish_event_clean_up(event);
}

static int s_copy_error_headers(
    struct aws_allocator *allocator,
    const struct aws_http_headers *source,
    struct aws_http_headers **dest) {

    *dest = NULL;
    if (!source) {
        return AWS_OP_SUCCESS;
    }

    struct aws_http_headers *headers = aws_http_headers_new(allocator);
    if (!headers) {
        return AWS_OP_ERR;
    }

    size_t num_headers = aws_http_headers_count(source);
    for (size_t i = 0; i < num_headers; i++) {
        struct aws_http_header header;
        AWS_ZERO_STRUCT(header);
        if (aws_http_headers_get_index(source, i, &header) || aws_http_headers_add_header(headers, &header)) {
            aws_http_headers_release(headers);
            return AWS_OP_ERR;
        }
    }

    *dest = headers;
    return AWS_OP_SUCCESS;
}

static struct s3_finish_event *s_finish_event_new(
    const struct aws_s3_meta_request_result *meta_request_result,
    struct s3_meta_request_binding *request_binding) {

    struct aws_allocator *allocator = aws_py_get_allocator();
    struct s3_finish_event *event = aws_mem_calloc(allocator, 1, sizeof(struct s3_finish_event));
    if (!event) {
        return NULL;
    }

    event->base.dispatch = s_finish_event_dispatch;
    event->base.clean_up = s_finish_event_base_clean_up;
    event->error_code = meta_request_result->error_code;
    event->response_status = meta_request_result->response_status;
    event->did_validate = meta_request_result->did_validate;
    event->validation_algorithm = meta_request_result->validation_algorithm;

    if (s_copy_error_headers(allocator, meta_request_result->error_response_headers, &event->error_response_headers)) {
        goto error;
    }

    if (meta_request_result->error_response_body) {
        struct aws_byte_cursor body_cursor = {
            .ptr = meta_request_result->error_response_body->buffer,
            .len = meta_request_result->error_response_body->len,
        };
        if (aws_byte_buf_init_copy_from_cursor(&event->error_response_body, allocator, body_cursor)) {
            goto error;
        }
    }

    if (meta_request_result->error_response_operation_name) {
        struct aws_byte_cursor operation_name =
            aws_byte_cursor_from_string(meta_request_result->error_response_operation_name);
        event->error_response_operation_name = aws_string_new_from_cursor(allocator, &operation_name);
        if (!event->error_response_operation_name) {
            goto error;
        }
    }

    event->request_binding = s_binding_acquire(request_binding);
    return event;

error:
    s_finish_event_clean_up(event);
    return NULL;
}

static int s_s3_request_on_headers(
    struct aws_s3_meta_request *meta_request,
    const struct aws_http_headers *headers,
    int response_status,
    void *user_data) {
    (void)meta_request;
    struct s3_meta_request_binding *request_binding = user_data;

    /*************** GIL ACQUIRE ***************/
    bool error = true;
    PyGILState_STATE state;
    if (aws_py_gilstate_ensure(&state)) {
        return AWS_OP_ERR; /* Python has shut down. Nothing matters anymore, but don't crash */
    }

    /* Build up a list of (name,value) tuples */
    PyObject *header_list = s_get_py_headers(headers);
    if (!header_list) {
        PyErr_WriteUnraisable(request_binding->py_core);
        goto done;
    }

    /* Deliver the built up list of (name,value) tuples */
    PyObject *result =
        PyObject_CallMethod(request_binding->py_core, "_on_headers", "(iO)", response_status, header_list);
    if (!result) {
        PyErr_WriteUnraisable(request_binding->py_core);
        goto done;
    }
    /* If user's callback raises an exception, _S3RequestCore._on_headers
     * stores it to throw later and returns False */
    error = (result == Py_False);
    Py_DECREF(result);
done:
    Py_XDECREF(header_list);
    PyGILState_Release(state);
    /*************** GIL RELEASE ***************/
    if (error) {
        return aws_raise_error(AWS_ERROR_CRT_CALLBACK_EXCEPTION);
    } else {
        return AWS_OP_SUCCESS;
    }
}

/* To avoid reporting progress to python too often. We cache it up and only report to python after at least 1 sec. */
static int s_record_progress(
    struct s3_meta_request_binding *request_binding,
    uint64_t length,
    uint64_t *progress_to_report) {

    *progress_to_report = 0;

    aws_mutex_lock(&request_binding->progress_lock);
    if (request_binding->progress_finishing) {
        aws_mutex_unlock(&request_binding->progress_lock);
        return AWS_OP_SUCCESS;
    }

    if (aws_add_u64_checked(request_binding->size_transferred, length, &request_binding->size_transferred)) {
        aws_mutex_unlock(&request_binding->progress_lock);
        /* Wow */
        return AWS_OP_ERR;
    }
    uint64_t now;
    if (aws_high_res_clock_get_ticks(&now)) {
        aws_mutex_unlock(&request_binding->progress_lock);
        return AWS_OP_ERR;
    }
    uint64_t nanos = 0;
    if (aws_sub_u64_checked(now, request_binding->last_sampled_time, &nanos)) {
        aws_mutex_unlock(&request_binding->progress_lock);
        return AWS_OP_ERR;
    }
    uint64_t sec = aws_timestamp_convert(nanos, AWS_TIMESTAMP_NANOS, AWS_TIMESTAMP_SECS, NULL);
    if (sec >= 1) {
        request_binding->last_sampled_time = now;
        *progress_to_report = request_binding->size_transferred;
        request_binding->size_transferred = 0;
        request_binding->active_progress_callbacks++;
    }
    aws_mutex_unlock(&request_binding->progress_lock);
    return AWS_OP_SUCCESS;
}

static void s_progress_callback_complete(struct s3_meta_request_binding *request_binding) {

    aws_mutex_lock(&request_binding->progress_lock);
    AWS_ASSERT(request_binding->active_progress_callbacks > 0);
    request_binding->active_progress_callbacks--;
    aws_condition_variable_notify_all(&request_binding->progress_signal);
    aws_mutex_unlock(&request_binding->progress_lock);
}

static int s_s3_request_on_body(
    struct aws_s3_meta_request *meta_request,
    const struct aws_byte_cursor *body,
    uint64_t range_start,
    void *user_data) {
    (void)meta_request;
    struct s3_meta_request_binding *request_binding = user_data;
    bool error = true;
    /*************** GIL ACQUIRE ***************/
    PyGILState_STATE state;
    PyObject *result = NULL;
    if (aws_py_gilstate_ensure(&state)) {
        return AWS_OP_ERR; /* Python has shut down. Nothing matters anymore, but don't crash */
    }

    result = PyObject_CallMethod(
        request_binding->py_core, "_on_body", "(y#K)", (const char *)(body->ptr), (Py_ssize_t)body->len, range_start);

    if (!result) {
        PyErr_WriteUnraisable(request_binding->py_core);
        goto done;
    }
    /* If user's callback raises an exception, _S3RequestCore._on_body
     * stores it to throw later and returns False */
    error = (result == Py_False);
    Py_DECREF(result);
done:
    PyGILState_Release(state);
    /*************** GIL RELEASE ***************/
    if (error) {
        return aws_raise_error(AWS_ERROR_CRT_CALLBACK_EXCEPTION);
    } else {
        return AWS_OP_SUCCESS;
    }
}

static void s_s3_request_on_finish(
    struct aws_s3_meta_request *meta_request,
    const struct aws_s3_meta_request_result *meta_request_result,
    void *user_data) {
    (void)meta_request;
    struct s3_meta_request_binding *request_binding = user_data;

    int error_code = meta_request_result->error_code;
    if (request_binding->finish_delivery_mode == S3_FINISH_DELIVERY_DISPATCHED) {

        struct s3_finish_event *event = s_finish_event_new(meta_request_result, request_binding);
        if (event) {
            event->final_progress = s_snapshot_final_progress(request_binding, error_code);
            aws_py_s3_finish_dispatcher_enqueue(request_binding->dispatcher, &event->base);
            return;
        }

        aws_py_s3_finish_dispatcher_record_fallback(request_binding->dispatcher);
        request_binding->finish_delivery_mode = S3_FINISH_DELIVERY_INLINE;
        if (request_binding->dispatcher_request_ref_held) {
            aws_py_s3_finish_dispatcher_release_request_ref(request_binding->dispatcher);
            request_binding->dispatcher_request_ref_held = false;
        }
    }

    uint64_t final_progress = s_snapshot_final_progress(request_binding, error_code);

    struct aws_byte_buf error_body;
    AWS_ZERO_STRUCT(error_body);
    if (meta_request_result->error_response_body) {
        error_body = *(meta_request_result->error_response_body);
    }

    const char *operation_name = NULL;
    if (meta_request_result->error_response_operation_name != NULL) {
        operation_name = aws_string_c_str(meta_request_result->error_response_operation_name);
    }

    s_call_py_on_finish(
        request_binding,
        error_code,
        meta_request_result->response_status,
        meta_request_result->error_response_headers,
        &error_body,
        operation_name,
        meta_request_result->did_validate,
        meta_request_result->validation_algorithm,
        final_progress);
}

/* Invoked when S3Request._binding gets cleaned up.
 * DO NOT destroy the C binding struct or anything inside it yet.
 * The user might have let S3Request get GC'd,
 * but the s3_meta_request_binding* must outlive the native aws_s3_meta_request* */
static void s_s3_meta_request_capsule_destructor(PyObject *capsule) {
    struct s3_meta_request_binding *meta_request = PyCapsule_GetPointer(capsule, s_capsule_name_s3_meta_request);

    if (meta_request->native) {
        aws_s3_meta_request_release(meta_request->native);
    } else {
        /* we hit this branch if things failed part way through setting up the binding,
         * before the native aws_s3_meta_request could be created. */
        s_binding_release(meta_request);
    }
}

/* Callback from C land, invoked when the underlying shutdown process finished */
static void s_s3_request_on_shutdown(void *user_data) {
    struct s3_meta_request_binding *request_binding = user_data;

    if (request_binding->finish_delivery_mode == S3_FINISH_DELIVERY_DISPATCHED) {

        s_binding_acquire(request_binding);
        aws_py_s3_finish_dispatcher_enqueue(request_binding->dispatcher, &request_binding->shutdown_event);
        s_binding_release(request_binding);
        return;
    }

    /*************** GIL ACQUIRE ***************/
    PyGILState_STATE state;
    if (aws_py_gilstate_ensure(&state)) {
        s_binding_release(request_binding);
        return; /* Python has shut down. Nothing matters anymore, but don't crash */
    }
    /* Clean thing up before invoking the callback, as the callback means everything has been shutdown, which is not
     * true if we clean the resource after the callback */

    PyObject *py_core = request_binding->py_core;
    Py_INCREF(py_core);
    if (request_binding->dispatcher_request_ref_held) {
        aws_py_s3_finish_dispatcher_release_request_ref(request_binding->dispatcher);
        request_binding->dispatcher_request_ref_held = false;
    }
    s_binding_release(request_binding);

    /* Deliver the built up list of (name,value) tuples */
    PyObject *result = PyObject_CallMethod(py_core, "_on_shutdown", NULL);
    if (!result) {
        PyErr_WriteUnraisable(py_core);
    }

    Py_XDECREF(py_core);
    PyGILState_Release(state);
    /*************** GIL RELEASE ***************/
}

static void s_s3_request_shutdown_event_dispatch(struct s3_finish_dispatcher_event *event) {

    struct s3_meta_request_binding *request_binding =
        AWS_CONTAINER_OF(event, struct s3_meta_request_binding, shutdown_event);
    struct s3_finish_callback_dispatcher *dispatcher = request_binding->dispatcher;

    PyGILState_STATE state;
    if (aws_py_gilstate_ensure(&state)) {
        if (request_binding->dispatcher_request_ref_held) {
            request_binding->dispatcher_request_ref_held = false;
            aws_py_s3_finish_dispatcher_release_request_ref(dispatcher);
        }
        s_binding_release(request_binding);
        return;
    }

    PyObject *py_core = request_binding->py_core;
    Py_INCREF(py_core);

    PyObject *result = PyObject_CallMethod(py_core, "_on_shutdown", NULL);
    if (!result) {
        PyErr_WriteUnraisable(py_core);
    } else {
        Py_DECREF(result);
    }

    if (request_binding->dispatcher_request_ref_held) {
        request_binding->dispatcher_request_ref_held = false;
        aws_py_s3_finish_dispatcher_release_request_ref(dispatcher);
    }
    s_binding_release(request_binding);

    Py_DECREF(py_core);
    PyGILState_Release(state);
}

static void s_s3_request_shutdown_event_clean_up(struct s3_finish_dispatcher_event *event) {

    struct s3_meta_request_binding *request_binding =
        AWS_CONTAINER_OF(event, struct s3_meta_request_binding, shutdown_event);
    struct s3_finish_callback_dispatcher *dispatcher = request_binding->dispatcher;
    if (request_binding->dispatcher_request_ref_held) {
        request_binding->dispatcher_request_ref_held = false;
        aws_py_s3_finish_dispatcher_release_request_ref(dispatcher);
    }
    s_binding_release(request_binding);
}

static void s_s3_request_on_progress(
    struct aws_s3_meta_request *meta_request,
    const struct aws_s3_meta_request_progress *progress,
    void *user_data) {

    (void)meta_request;
    struct s3_meta_request_binding *request_binding = user_data;

    uint64_t progress_to_report = 0;
    if (s_record_progress(request_binding, progress->bytes_transferred, &progress_to_report)) {
        return;
    }

    if (progress_to_report) {
        /*************** GIL ACQUIRE ***************/
        PyGILState_STATE state;
        if (aws_py_gilstate_ensure(&state)) {
            s_progress_callback_complete(request_binding);
            return; /* Python has shut down. Nothing matters anymore, but don't crash */
        }
        PyObject *result = PyObject_CallMethod(request_binding->py_core, "_on_progress", "(K)", progress_to_report);
        if (result) {
            Py_DECREF(result);
        } else {
            PyErr_WriteUnraisable(request_binding->py_core);
        }
        PyGILState_Release(state);
        /*************** GIL RELEASE ***************/
        s_progress_callback_complete(request_binding);
    }
}

PyObject *aws_py_s3_client_make_meta_request(PyObject *self, PyObject *args) {
    (void)self;

    struct aws_allocator *allocator = aws_py_get_allocator();

    PyObject *py_s3_request;                           /* O */
    PyObject *s3_client_py;                            /* O */
    PyObject *http_request_py;                         /* O */
    int type;                                          /* i */
    const char *operation_name;                        /* z */
    PyObject *signing_config_py;                       /* O */
    PyObject *credential_provider_py;                  /* O */
    const char *recv_filepath;                         /* z */
    const char *recv_final_filepath;                   /* z */
    int recv_file_delete_on_failure;                   /* p - boolean predicate */
    const char *send_filepath;                         /* z */
    struct aws_byte_cursor region;                     /* s# */
    enum aws_s3_checksum_algorithm checksum_algorithm; /* i */
    enum aws_s3_checksum_location checksum_location;   /* i */
    int validate_response_checksum;                    /* p - boolean predicate */
    uint64_t part_size;                                /* K */
    uint64_t multipart_upload_threshold;               /* K */
    int fio_options_set;                               /* p - boolean predicate */
    int should_stream;                                 /* p - boolean predicate */
    double disk_throughput_gbps;                       /* d */
    int direct_io;                                     /* p - boolean predicate */
    uint64_t max_active_connections_override;          /* K */
    PyObject *object_size_hint_py;                     /* O */
    int has_on_headers;                                /* p - boolean predicate */
    PyObject *py_core;                                 /* O */
    if (!PyArg_ParseTuple(
            args,
            "OOOizOOzzpzs#iipKKppdpKOpO",
            &py_s3_request,
            &s3_client_py,
            &http_request_py,
            &type,
            &operation_name,
            &signing_config_py,
            &credential_provider_py,
            &recv_filepath,
            &recv_final_filepath,
            &recv_file_delete_on_failure,
            &send_filepath,
            &region.ptr,
            &region.len,
            &checksum_algorithm,
            &checksum_location,
            &validate_response_checksum,
            &part_size,
            &multipart_upload_threshold,
            &fio_options_set,
            &should_stream,
            &disk_throughput_gbps,
            &direct_io,
            &max_active_connections_override,
            &object_size_hint_py,
            &has_on_headers,
            &py_core)) {
        return NULL;
    }

    uint64_t object_size_hint = 0;
    uint64_t *object_size_hint_ptr = NULL;
    if (object_size_hint_py != Py_None) {
        unsigned long long object_size_hint_value = PyLong_AsUnsignedLongLong(object_size_hint_py);
        if (object_size_hint_value == (unsigned long long)-1 && PyErr_Occurred()) {
            return NULL;
        }
        object_size_hint = (uint64_t)object_size_hint_value;
        object_size_hint_ptr = &object_size_hint;
    }

    struct s3_client_binding *s3_client_binding = aws_py_get_s3_client_binding(s3_client_py);
    if (!s3_client_binding) {
        return NULL;
    }

    struct aws_http_message *http_request = aws_py_get_http_message(http_request_py);
    if (!http_request) {
        return NULL;
    }

    struct aws_signing_config_aws *signing_config = NULL;
    if (signing_config_py != Py_None) {
        signing_config = aws_py_get_signing_config(signing_config_py);
        if (!signing_config) {
            return NULL;
        }
    }

    struct aws_credentials_provider *credential_provider = NULL;
    if (credential_provider_py != Py_None) {
        credential_provider = aws_py_get_credentials_provider(credential_provider_py);
        if (!credential_provider) {
            return NULL;
        }
    }

    struct aws_signing_config_aws signing_config_from_credentials_provider;
    AWS_ZERO_STRUCT(signing_config_from_credentials_provider);
    if (credential_provider) {
        aws_s3_init_default_signing_config(&signing_config_from_credentials_provider, region, credential_provider);
        signing_config = &signing_config_from_credentials_provider;
    }

    struct aws_s3_checksum_config checksum_config = {
        .checksum_algorithm = checksum_algorithm,
        .location = checksum_location,
        .validate_response_checksum = validate_response_checksum != 0,
    };

    struct s3_meta_request_binding *meta_request = aws_mem_calloc(allocator, 1, sizeof(struct s3_meta_request_binding));
    if (!meta_request) {
        return PyErr_AwsLastError();
    }
    aws_ref_count_init(&meta_request->ref_count, meta_request, s_binding_destroy);
    meta_request->shutdown_event.dispatch = s_s3_request_shutdown_event_dispatch;
    meta_request->shutdown_event.clean_up = s_s3_request_shutdown_event_clean_up;
    meta_request->finish_delivery_mode = S3_FINISH_DELIVERY_INLINE;
    if (aws_mutex_init(&meta_request->progress_lock)) {
        s_binding_release(meta_request);
        return PyErr_AwsLastError();
    }
    meta_request->progress_lock_initialized = true;
    if (aws_condition_variable_init(&meta_request->progress_signal)) {
        s_binding_release(meta_request);
        return PyErr_AwsLastError();
    }
    meta_request->progress_signal_initialized = true;

    /* From hereon, we need to clean up if errors occur */

    PyObject *capsule =
        PyCapsule_New(meta_request, s_capsule_name_s3_meta_request, s_s3_meta_request_capsule_destructor);
    if (!capsule) {
        s_binding_release(meta_request);
        return NULL;
    }
    struct aws_s3_file_io_options fio_opts = {
        .should_stream = should_stream,
        .disk_throughput_gbps = disk_throughput_gbps,
        .direct_io = direct_io,
    };

    meta_request->py_core = py_core;
    Py_INCREF(meta_request->py_core);

    if (s3_client_binding->use_done_callback_dispatcher &&
        aws_py_s3_client_ensure_finish_dispatcher(s3_client_binding) == AWS_OP_SUCCESS) {

        meta_request->dispatcher = aws_py_s3_finish_dispatcher_acquire_request_ref(s3_client_binding);
        if (meta_request->dispatcher) {
            meta_request->dispatcher_request_ref_held = true;
            meta_request->finish_delivery_mode = S3_FINISH_DELIVERY_DISPATCHED;
        }
    }

    struct aws_s3_meta_request_options s3_meta_request_opt = {
        .type = type,
        .operation_name = aws_byte_cursor_from_c_str(operation_name),
        .message = http_request,
        .signing_config = signing_config,
        .checksum_config = &checksum_config,
        .send_filepath = aws_byte_cursor_from_c_str(send_filepath),
        .recv_filepath = aws_byte_cursor_from_c_str(recv_filepath),
        .recv_final_filepath = aws_byte_cursor_from_c_str(recv_final_filepath),
        .recv_file_delete_on_failure = recv_file_delete_on_failure != 0,
        .headers_callback = has_on_headers ? s_s3_request_on_headers : NULL,
        .body_callback = s_s3_request_on_body,
        .finish_callback = s_s3_request_on_finish,
        .shutdown_callback = s_s3_request_on_shutdown,
        .progress_callback = s_s3_request_on_progress,
        .part_size = part_size,
        .multipart_upload_threshold = multipart_upload_threshold,
        /* If fio options not set, let native code to decide the default instead */
        .fio_opts = fio_options_set ? &fio_opts : NULL,
        .max_active_connections_override = max_active_connections_override,
        .object_size_hint = object_size_hint_ptr,
        .user_data = meta_request,
    };

    if (aws_high_res_clock_get_ticks(&meta_request->last_sampled_time)) {
        goto error;
    }
    meta_request->native = aws_s3_client_make_meta_request(s3_client_binding->native, &s3_meta_request_opt);
    if (meta_request->native == NULL) {
        PyErr_SetAwsLastError();
        goto error;
    }

    return capsule;

error:
    Py_DECREF(capsule);
    return NULL;
}

PyObject *aws_py_s3_meta_request_cancel(PyObject *self, PyObject *args) {
    (void)self;

    PyObject *py_meta_request = NULL;
    if (!PyArg_ParseTuple(args, "O", &py_meta_request)) {
        return NULL;
    }

    struct aws_s3_meta_request *meta_request = NULL;
    meta_request = aws_py_get_s3_meta_request(py_meta_request);
    if (!meta_request) {
        return NULL;
    }

    aws_s3_meta_request_cancel(meta_request);

    Py_RETURN_NONE;
}
