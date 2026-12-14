#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    talon_fuzz_core::fuzz_gateway_s3_azure(data);
});
