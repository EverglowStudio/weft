//! SQLite owns the registration, but retains no Rust allocation or borrowed state.
//!
//! API contracts: https://www.sqlite.org/c3ref/create_function.html,
//! https://www.sqlite.org/c3ref/auto_extension.html,
//! https://www.sqlite.org/c3ref/value_blob.html and
//! https://www.sqlite.org/c3ref/result_blob.html.
#![deny(unsafe_op_in_unsafe_fn)]

#[cfg(not(target_arch = "wasm32"))]
use libsqlite3_sys as ffi;
#[cfg(target_arch = "wasm32")]
use sqlite_wasm_rs as ffi;
use std::{ffi::c_int, panic::catch_unwind, ptr};

#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn configure(options: &mut sea_orm::ConnectOptions) {
    options.map_sqlx_sqlite_pool_opts(|pool| {
        pool.after_connect(|connection, _| {
            Box::pin(async move {
                let mut handle = connection.lock_handle().await?;
                // SAFETY: SQLx's guard excludes its worker for the whole registration.
                // The handle stays live and is not retained by our implementation.
                let code = unsafe { register(handle.as_raw_handle().as_ptr()) };
                if code != ffi::SQLITE_OK {
                    return Err(sqlx::Error::Protocol(format!(
                        "weft_item_shuffle registration failed (SQLite code {code})"
                    )));
                }
                Ok(())
            })
        })
    });
}

#[cfg(target_arch = "wasm32")]
pub(crate) fn register_auto_extension() -> Result<(), sea_orm::DbErr> {
    // SAFETY: sqlite-wasm-rs exposes the actual three-argument entry-point ABI.
    // This statically linked function outlives SQLite in this Worker/module;
    // it captures nothing. SQLite deduplicates repeated registration itself.
    let code = unsafe { ffi::sqlite3_auto_extension(Some(extension_entry)) };
    if code != ffi::SQLITE_OK {
        return Err(sea_orm::DbErr::Conn(sea_orm::RuntimeErr::Internal(
            format!("weft_item_shuffle auto-extension failed (SQLite code {code})"),
        )));
    }
    Ok(())
}

#[cfg(target_arch = "wasm32")]
unsafe extern "C" fn extension_entry(
    connection: *mut ffi::sqlite3,
    error_message: *mut *mut std::ffi::c_char,
    _api: *const ffi::sqlite3_api_routines,
) -> c_int {
    // SAFETY: SQLite calls this synchronously while opening a live connection.
    // register only invokes C APIs and cannot panic or retain the handle.
    let code = unsafe { register(connection) };
    if code != ffi::SQLITE_OK {
        let message = c"weft_item_shuffle registration failed".to_bytes_with_nul();
        // SAFETY: SQLite provides a writable error output initialized to NULL.
        // The allocation includes the terminator and uses SQLite's allocator;
        // SQLite frees it after this callback, including failed connection opens.
        unsafe {
            let allocation = ffi::sqlite3_malloc(message.len() as c_int).cast::<u8>();
            if allocation.is_null() {
                return ffi::SQLITE_NOMEM;
            }
            ptr::copy_nonoverlapping(message.as_ptr(), allocation, message.len());
            *error_message = allocation.cast();
        }
    }
    code
}

/// The caller must own a live connection exclusively for this call.
unsafe fn register(connection: *mut ffi::sqlite3) -> c_int {
    // SAFETY: The caller excludes concurrent handle use. Name and callback are
    // static, arity is exactly two, and no pApp state is allocated or transferred.
    // There is consequently nothing to destroy on failure, replacement or close.
    unsafe {
        ffi::sqlite3_create_function_v2(
            connection,
            c"weft_item_shuffle".as_ptr(),
            2,
            ffi::SQLITE_UTF8 | ffi::SQLITE_DETERMINISTIC | ffi::SQLITE_INNOCUOUS,
            ptr::null_mut(),
            Some(shuffle),
            None,
            None,
            None,
        )
    }
}

unsafe extern "C" fn shuffle(
    context: *mut ffi::sqlite3_context,
    argc: c_int,
    argv: *mut *mut ffi::sqlite3_value,
) {
    let result = catch_unwind(|| {
        if argc != 2 {
            return Err(ffi::SQLITE_MISUSE);
        }
        // SAFETY: SQLite supplies two initialized protected value pointers for
        // this registered arity, valid only during this callback. Copy each input
        // before examining the next; no SQLite-owned reference escapes.
        let (seed, id) = unsafe { (text::<16>(*argv)?, uuid_bytes(*argv.add(1))?) };
        super::key(&seed, &id).ok_or(ffi::SQLITE_MISMATCH)
    });
    match result {
        Ok(Ok(key)) => {
            // SAFETY: key is a live 16-byte array. TRANSIENT copies all bytes
            // before returning, so SQLite never retains the stack allocation.
            unsafe {
                ffi::sqlite3_result_blob(context, key.as_ptr().cast(), 16, ffi::SQLITE_TRANSIENT());
            }
        }
        Ok(Err(code)) => {
            // SAFETY: context is live on SQLite's callback thread.
            unsafe { report_error(context, code) };
        }
        Err(payload) => {
            // Dropping an arbitrary panic payload can panic again. Leak only that
            // exceptional payload and translate the unwind before leaving C ABI.
            // With panic=abort, Rust aborts instead; it still cannot unwind into C.
            std::mem::forget(payload);
            // SAFETY: context is still live after a caught Rust unwind.
            unsafe { report_error(context, ffi::SQLITE_ERROR) };
        }
    }
}

/// Copy a fixed-size UTF-8 TEXT value while its protected SQLite value is live.
unsafe fn text<const N: usize>(value: *mut ffi::sqlite3_value) -> Result<[u8; N], c_int> {
    // SAFETY: The caller supplies a protected callback value. Inspect the type
    // before any conversion so integers, NULL and BLOBs are never silently cast.
    if unsafe { ffi::sqlite3_value_type(value) } != ffi::SQLITE_TEXT {
        return Err(ffi::SQLITE_MISMATCH);
    }
    // SAFETY: value_bytes measures the UTF-8 representation. Request the pointer
    // afterwards: a conversion may invalidate an earlier pointer. No SQLite call
    // occurs between obtaining this pointer and copying its checked byte range.
    let length = unsafe { ffi::sqlite3_value_bytes(value) };
    let bytes = unsafe { ffi::sqlite3_value_text(value) };
    if bytes.is_null() {
        return Err(ffi::SQLITE_NOMEM);
    }
    if length != N as c_int {
        return Err(ffi::SQLITE_MISMATCH);
    }
    let mut result = [0; N];
    // SAFETY: bytes points to length initialized bytes owned by this SQLite
    // value; the separate destination has exactly N bytes and cannot overlap.
    unsafe { ptr::copy_nonoverlapping(bytes, result.as_mut_ptr(), N) };
    Ok(result)
}

/// Copy UUID16 while its protected SQLite BLOB value is live.
unsafe fn uuid_bytes(value: *mut ffi::sqlite3_value) -> Result<[u8; 16], c_int> {
    // SAFETY: The caller supplies a protected callback value. Inspect the type
    // before any conversion so TEXT, integers and NULL are never silently cast.
    if unsafe { ffi::sqlite3_value_type(value) } != ffi::SQLITE_BLOB {
        return Err(ffi::SQLITE_MISMATCH);
    }
    // SAFETY: The protected BLOB's byte count is available on this thread.
    // Reject all wrong lengths before requesting a pointer, including the empty
    // BLOB whose valid representation may be NULL.
    if unsafe { ffi::sqlite3_value_bytes(value) } != 16 {
        return Err(ffi::SQLITE_MISMATCH);
    }
    // SAFETY: Request the pointer after value_bytes; no SQLite call occurs
    // between obtaining it and copying the checked 16-byte range.
    let bytes = unsafe { ffi::sqlite3_value_blob(value) }.cast::<u8>();
    if bytes.is_null() {
        return Err(ffi::SQLITE_NOMEM);
    }
    let mut result = [0; 16];
    // SAFETY: bytes points to 16 initialized SQLite-owned bytes. The separate
    // stack destination has the same length and cannot overlap that allocation.
    unsafe { ptr::copy_nonoverlapping(bytes, result.as_mut_ptr(), 16) };
    Ok(result)
}

/// The context must belong to the current SQLite callback thread.
unsafe fn report_error(context: *mut ffi::sqlite3_context, code: c_int) {
    // SAFETY: All messages are static, terminated and contain no user input.
    // These result APIs copy their message and retain no Rust-owned allocation.
    unsafe {
        if code == ffi::SQLITE_NOMEM {
            ffi::sqlite3_result_error_nomem(context);
        } else {
            let message = if code == ffi::SQLITE_MISMATCH {
                c"weft_item_shuffle expects a 16-digit lowercase hex seed as TEXT and a 16-byte UUID as BLOB"
            } else {
                c"weft_item_shuffle callback failed"
            };
            ffi::sqlite3_result_error(context, message.as_ptr(), -1);
            ffi::sqlite3_result_error_code(context, code);
        }
    }
}
