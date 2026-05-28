//! Safe Rust bindings over the Stratum C ABI.
//!
//! The shared library `libstratum` must be on the dylib search path at runtime
//! (set `DYLD_LIBRARY_PATH` on macOS or `LD_LIBRARY_PATH` on Linux). The crate's
//! `build.rs` links against `STRATUM_LIB_DIR` or `../../code/build` by default.

use std::ffi::{c_char, c_int, c_void, CStr, CString};

#[repr(C)]
struct CConfig {
    shards: u64,
    queue_size: u64,
    expected_keys: u64,
    local_k: u64,
    global_k: u64,
    topk_buffer: u64,
    merge_interval_ms: u64,
}

extern "C" {
    fn stratum_pipeline_new(cfg: *const CConfig) -> *mut c_void;
    fn stratum_pipeline_free(p: *mut c_void);
    fn stratum_ingest(p: *mut c_void, shard: u32, value: u64) -> c_int;
    fn stratum_ingest_bulk(p: *mut c_void, vals: *const u64, n: u64, hint: i32) -> u64;
    fn stratum_global_topk(p: *mut c_void, out: *mut u64, cap: u64) -> u64;
    fn stratum_merge_generation(p: *mut c_void) -> u64;
    fn stratum_shards(p: *mut c_void) -> u64;

    fn stratum_filter_new(expected_keys: u64, shards: u64) -> *mut c_void;
    fn stratum_filter_load(path: *const c_char) -> *mut c_void;
    fn stratum_filter_free(f: *mut c_void);
    fn stratum_filter_build_shard(f: *mut c_void, shard: u32, keys: *const u64, n: u64) -> u64;
    fn stratum_filter_contains(f: *mut c_void, shard: u32, key: u64) -> c_int;
    fn stratum_filter_save(f: *mut c_void, path: *const c_char) -> c_int;
    fn stratum_filter_shards(f: *mut c_void) -> u64;
    fn stratum_filter_blocks_per_shard(f: *mut c_void) -> u64;
    fn stratum_filter_footprint_bytes(f: *mut c_void) -> u64;

    fn stratum_version() -> *const c_char;
    fn stratum_build_flags() -> u64;
}

#[derive(Clone, Copy, Debug)]
pub struct PipelineConfig {
    pub shards: u64,
    pub queue_size: u64,
    pub expected_keys: u64,
    pub local_k: u64,
    pub global_k: u64,
    pub topk_buffer: u64,
    pub merge_interval_ms: u64,
}

impl Default for PipelineConfig {
    fn default() -> Self {
        Self {
            shards: 4,
            queue_size: 1 << 14,
            expected_keys: 1_000_000,
            local_k: 1024,
            global_k: 1024,
            topk_buffer: 4096,
            merge_interval_ms: 50,
        }
    }
}

pub struct Pipeline {
    h: *mut c_void,
    capacity: u64,
}

impl Pipeline {
    pub fn new(cfg: PipelineConfig) -> Option<Self> {
        let cc = CConfig {
            shards: cfg.shards,
            queue_size: cfg.queue_size,
            expected_keys: cfg.expected_keys,
            local_k: cfg.local_k,
            global_k: cfg.global_k,
            topk_buffer: cfg.topk_buffer,
            merge_interval_ms: cfg.merge_interval_ms,
        };
        let h = unsafe { stratum_pipeline_new(&cc) };
        if h.is_null() { return None; }
        Some(Self { h, capacity: cfg.global_k })
    }

    pub fn ingest(&self, shard: u32, value: u64) -> bool {
        unsafe { stratum_ingest(self.h, shard, value) == 1 }
    }

    pub fn ingest_bulk(&self, values: &[u64], shard_hint: i32) -> u64 {
        unsafe { stratum_ingest_bulk(self.h, values.as_ptr(), values.len() as u64, shard_hint) }
    }

    pub fn global_topk(&self) -> Vec<u64> {
        let mut buf = vec![0u64; self.capacity as usize];
        let n = unsafe { stratum_global_topk(self.h, buf.as_mut_ptr(), self.capacity) };
        buf.truncate(n as usize);
        buf
    }

    pub fn merge_generation(&self) -> u64 { unsafe { stratum_merge_generation(self.h) } }
    pub fn shards(&self) -> u64 { unsafe { stratum_shards(self.h) } }
}

impl Drop for Pipeline {
    fn drop(&mut self) { unsafe { stratum_pipeline_free(self.h); } }
}

unsafe impl Send for Pipeline {}
unsafe impl Sync for Pipeline {}

pub struct Filter { h: *mut c_void }

impl Filter {
    pub fn new(expected_keys: u64, shards: u64) -> Option<Self> {
        let h = unsafe { stratum_filter_new(expected_keys, shards) };
        if h.is_null() { None } else { Some(Self { h }) }
    }

    pub fn load(path: &str) -> Option<Self> {
        let c = CString::new(path).ok()?;
        let h = unsafe { stratum_filter_load(c.as_ptr()) };
        if h.is_null() { None } else { Some(Self { h }) }
    }

    /// Returns the count of blocks that could not be built (0 = perfect build).
    pub fn build_shard(&self, shard: u32, keys: &[u64]) -> u64 {
        unsafe { stratum_filter_build_shard(self.h, shard, keys.as_ptr(), keys.len() as u64) }
    }

    pub fn contains(&self, shard: u32, key: u64) -> bool {
        unsafe { stratum_filter_contains(self.h, shard, key) == 1 }
    }

    pub fn save(&self, path: &str) -> std::io::Result<()> {
        let c = CString::new(path).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        let rc = unsafe { stratum_filter_save(self.h, c.as_ptr()) };
        if rc == 0 { Ok(()) } else { Err(std::io::Error::other("stratum_filter_save failed")) }
    }

    pub fn shards(&self) -> u64 { unsafe { stratum_filter_shards(self.h) } }
    pub fn blocks_per_shard(&self) -> u64 { unsafe { stratum_filter_blocks_per_shard(self.h) } }
    pub fn footprint_bytes(&self) -> u64 { unsafe { stratum_filter_footprint_bytes(self.h) } }
}

impl Drop for Filter {
    fn drop(&mut self) { unsafe { stratum_filter_free(self.h); } }
}

unsafe impl Send for Filter {}
unsafe impl Sync for Filter {}

pub fn version() -> &'static str {
    unsafe { CStr::from_ptr(stratum_version()).to_str().unwrap_or("?") }
}
pub fn build_flags() -> u64 { unsafe { stratum_build_flags() } }
pub fn has_avx512_vpopcnt() -> bool { build_flags() & 1 != 0 }

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn version_string() { assert_eq!(version(), "0.7.0"); }
    #[test]
    fn pipeline_roundtrip() {
        let p = Pipeline::new(PipelineConfig {
            shards: 2, queue_size: 4096, local_k: 16, global_k: 16,
            topk_buffer: 64, merge_interval_ms: 15, ..Default::default()
        }).unwrap();
        let data: Vec<u64> = (1..50_000u64).collect();
        let accepted = p.ingest_bulk(&data, -1);
        assert!(accepted > 0);
        std::thread::sleep(std::time::Duration::from_millis(60));
        let top = p.global_topk();
        assert!(!top.is_empty());
        for w in top.windows(2) { assert!(w[0] >= w[1]); }
    }
    #[test]
    fn filter_membership() {
        let f = Filter::new(5000, 1).unwrap();
        let keys: Vec<u64> = (0..5000u64).map(|i| i.wrapping_mul(0x9E3779B97F4A7C15)).collect();
        assert_eq!(f.build_shard(0, &keys), 0);
        for &k in &keys { assert!(f.contains(0, k)); }
    }
}
