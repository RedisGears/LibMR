/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of (a) the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

use crate::libmr_c_raw::bindings::{
    MRError, MRObjectType, MR_ErrorCreate, MR_RegisterObject, MR_SerializationCtxReadBuffer,
    MR_SerializationCtxWriteBuffer, ReaderSerializationCtx, WriteSerializationCtx,
};

use std::os::raw::{c_char, c_void};

use serde_json::{from_str, to_string};

use serde::ser::Serialize;

use serde::de::Deserialize;

use std::slice;
use std::str;

pub extern "C" fn rust_obj_free<T: BaseObject>(ctx: *mut c_void) {
    unsafe { Box::from_raw(ctx as *mut T) };
}

pub extern "C" fn rust_obj_dup<T: BaseObject>(arg: *mut c_void) -> *mut c_void {
    let obj = unsafe { &mut *(arg as *mut T) };
    let mut obj = obj.clone();
    obj.init();
    Box::into_raw(Box::new(obj)) as *mut c_void
}

pub extern "C" fn rust_obj_serialize<T: BaseObject>(
    sctx: *mut WriteSerializationCtx,
    arg: *mut c_void,
    error: *mut *mut MRError,
) {
    let obj = unsafe { &mut *(arg as *mut T) };
    let s = to_string(obj).unwrap();
    unsafe {
        MR_SerializationCtxWriteBuffer(sctx, s.as_ptr() as *const c_char, s.len(), error);
    }
}

pub extern "C" fn rust_obj_deserialize<T: BaseObject>(
    sctx: *mut ReaderSerializationCtx,
    error: *mut *mut MRError,
) -> *mut c_void {
    if error.is_null() {
        return std::ptr::null_mut();
    }

    let mut len: usize = 0;
    let s = unsafe { MR_SerializationCtxReadBuffer(sctx, &mut len as *mut usize, error) };
    if !(unsafe { *error }).is_null() {
        return std::ptr::null_mut();
    }

    if s.is_null() || len > isize::MAX as usize {
        set_deserialize_error(error, "invalid serialized object buffer");
        return std::ptr::null_mut();
    }
    let bytes = unsafe { slice::from_raw_parts(s as *const u8, len) };
    let s = match str::from_utf8(bytes) {
        Ok(s) => s,
        Err(err) => {
            set_deserialize_error(error, &format!("invalid UTF-8 in serialized object: {err}"));
            return std::ptr::null_mut();
        }
    };
    let mut obj: T = match from_str(s) {
        Ok(obj) => obj,
        Err(err) => {
            set_deserialize_error(error, &format!("invalid serialized object: {err}"));
            return std::ptr::null_mut();
        }
    };
    obj.init();
    Box::into_raw(Box::new(obj)) as *mut c_void
}

pub(crate) fn set_deserialize_error(error: *mut *mut MRError, message: &str) {
    if error.is_null() {
        return;
    }
    unsafe {
        if (*error).is_null() {
            *error = MR_ErrorCreate(message.as_ptr() as *const c_char, message.len());
        }
    }
}

/// All the types which are required to work with MR API are required to
/// have an implementation of this trait.
pub trait BaseObject: Clone + Serialize + Deserialize<'static> {
    fn get_name() -> &'static str;
    fn init(&mut self) {}
}

pub(crate) fn register<T: BaseObject>() -> *mut MRObjectType {
    unsafe {
        let obj = Box::into_raw(Box::new(MRObjectType {
            type_: T::get_name().as_ptr() as *mut c_char,
            id: 0,
            free: Some(rust_obj_free::<T>),
            dup: Some(rust_obj_dup::<T>),
            serialize: Some(rust_obj_serialize::<T>),
            deserialize: Some(rust_obj_deserialize::<T>),
        }));

        MR_RegisterObject(obj);

        obj
    }
}
