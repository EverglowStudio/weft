//! The four DNS-SD functions used by the macOS registration owner.
//!
//! Matches the public macOS 27 SDK dns_sd.h: DNSServiceFlags is uint32_t,
//! DNSServiceErrorType is int32_t, dnssd_sock_t is int, and DNSSD_API is C.
use std::ffi::{c_char, c_int, c_void};

#[repr(C)]
pub(super) struct Service {
    _opaque: [u8; 0],
}

pub(super) type ServiceRef = *mut Service;
pub(super) type RegisterReply = unsafe extern "C" fn(
    ServiceRef,
    u32,
    i32,
    *const c_char,
    *const c_char,
    *const c_char,
    *mut c_void,
);

// These symbols are exported by macOS libSystem. No dispatch queue is installed:
// callbacks are delivered only by ProcessResult on the registration owner thread.
#[link(name = "System")]
unsafe extern "C" {
    fn DNSServiceRegister(
        service: *mut ServiceRef,
        flags: u32,
        interface_index: u32,
        name: *const c_char,
        regtype: *const c_char,
        domain: *const c_char,
        host: *const c_char,
        port: u16,
        txt_len: u16,
        txt: *const c_void,
        callback: Option<RegisterReply>,
        context: *mut c_void,
    ) -> i32;
    fn DNSServiceRefSockFD(service: ServiceRef) -> c_int;
    fn DNSServiceProcessResult(service: ServiceRef) -> i32;
    fn DNSServiceRefDeallocate(service: ServiceRef);
}

// The table isolates deterministic failure contracts in tests. Production has
// exactly one implementation: the four linked SDK functions above. Every entry
// must obey that API's pointer, callback, thread and deallocation contracts.
#[derive(Clone, Copy)]
pub(super) struct Api {
    pub register: unsafe extern "C" fn(
        *mut ServiceRef,
        u32,
        u32,
        *const c_char,
        *const c_char,
        *const c_char,
        *const c_char,
        u16,
        u16,
        *const c_void,
        Option<RegisterReply>,
        *mut c_void,
    ) -> i32,
    pub socket: unsafe extern "C" fn(ServiceRef) -> c_int,
    pub process: unsafe extern "C" fn(ServiceRef) -> i32,
    pub deallocate: unsafe extern "C" fn(ServiceRef),
}

pub(super) const SYSTEM: Api = Api {
    register: DNSServiceRegister,
    socket: DNSServiceRefSockFD,
    process: DNSServiceProcessResult,
    deallocate: DNSServiceRefDeallocate,
};
