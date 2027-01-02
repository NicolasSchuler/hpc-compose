#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    hpc_compose::job::fuzzing::fuzz_sampler_jsonl(data);
});
