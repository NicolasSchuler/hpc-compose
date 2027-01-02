//! Dynamic NVML library probing, per-device query measurements, and bounded
//! `nvidia-smi` baseline comparison.

#![deny(unsafe_op_in_unsafe_fn, clippy::undocumented_unsafe_blocks)]

use std::ffi::{CStr, CString};
use std::process::Command;
use std::time::{Duration, Instant};

use super::{NvidiaSmiComparison, NvmlCapability, NvmlDeviceMeasurement, NvmlMeasurement};

pub(super) const NVML_LIBRARY_NAME: &str = "libnvidia-ml.so.1";
pub(super) const NVML_SUCCESS: i32 = 0;
pub(super) const NVML_ERROR_INSUFFICIENT_SIZE: i32 = 7;
const NVML_EVENT_TYPE_SINGLE_BIT_ECC_ERROR: u64 = 0x0000_0000_0000_0001;
const NVML_EVENT_TYPE_DOUBLE_BIT_ECC_ERROR: u64 = 0x0000_0000_0000_0002;
const NVML_EVENT_TYPE_PSTATE: u64 = 0x0000_0000_0000_0004;
pub(super) const NVML_EVENT_TYPE_XID_CRITICAL_ERROR: u64 = 0x0000_0000_0000_0008;
const NVML_EVENT_TYPE_CLOCK: u64 = 0x0000_0000_0000_0010;
const NVML_EVENT_TYPE_POWER_SOURCE_CHANGE: u64 = 0x0000_0000_0000_0080;
const NVML_EVENT_TYPE_CLOCK_CHANGE: u64 = 0x0000_0000_0000_0100;

pub(super) trait DynamicLibraryLoader {
    fn open(&self, name: &CStr) -> std::result::Result<Box<dyn DynamicLibrary>, String>;
}

pub(super) trait DynamicLibrary {
    unsafe fn symbol(&self, name: &str) -> std::result::Result<*mut libc::c_void, String>;
}

#[cfg(unix)]
struct UnixDynamicLibraryLoader;

#[cfg(unix)]
struct UnixDynamicLibrary {
    handle: *mut libc::c_void,
}

#[cfg(unix)]
impl Drop for UnixDynamicLibrary {
    fn drop(&mut self) {
        // SAFETY: `self.handle` was returned by `libc::dlopen`, is non-null,
        // and is closed once when this owner drops after all symbol calls end.
        unsafe {
            libc::dlclose(self.handle);
        }
    }
}

#[cfg(unix)]
impl DynamicLibraryLoader for UnixDynamicLibraryLoader {
    fn open(&self, name: &CStr) -> std::result::Result<Box<dyn DynamicLibrary>, String> {
        // SAFETY: `name` is a valid NUL-terminated C string for `libc::dlopen`.
        let handle = unsafe { libc::dlopen(name.as_ptr(), libc::RTLD_NOW) };
        if handle.is_null() {
            Err(dlerror_message()
                .unwrap_or_else(|| format!("failed to dlopen {}", name.to_string_lossy())))
        } else {
            Ok(Box::new(UnixDynamicLibrary { handle }))
        }
    }
}

#[cfg(unix)]
impl DynamicLibrary for UnixDynamicLibrary {
    unsafe fn symbol(&self, name: &str) -> std::result::Result<*mut libc::c_void, String> {
        let name = CString::new(name).map_err(|err| err.to_string())?;
        // SAFETY: clearing any stale thread-local `dlerror` state before `dlsym`.
        unsafe {
            libc::dlerror();
        }
        // SAFETY: `self.handle` is a live `dlopen` handle and `name` is a valid
        // NUL-terminated C string.
        let symbol = unsafe { libc::dlsym(self.handle, name.as_ptr()) };
        if symbol.is_null() {
            Err(dlerror_message()
                .unwrap_or_else(|| format!("missing symbol {}", name.to_string_lossy())))
        } else {
            Ok(symbol)
        }
    }
}

#[cfg(unix)]
fn dlerror_message() -> Option<String> {
    // SAFETY: `libc::dlerror` returns either NULL or a valid NUL-terminated
    // error string owned by the dynamic linker until the next dl* call on this thread.
    let error = unsafe { libc::dlerror() };
    if error.is_null() {
        None
    } else {
        Some(
            // SAFETY: `error` was just checked non-null and points to a valid
            // NUL-terminated C string from `dlerror`.
            unsafe { CStr::from_ptr(error) }
                .to_string_lossy()
                .into_owned(),
        )
    }
}

#[cfg(not(unix))]
struct UnsupportedDynamicLibraryLoader;

#[cfg(not(unix))]
impl DynamicLibraryLoader for UnsupportedDynamicLibraryLoader {
    fn open(&self, _name: &CStr) -> std::result::Result<Box<dyn DynamicLibrary>, String> {
        Err("dynamic library loading is not implemented for this platform".to_string())
    }
}

pub(super) type NvmlDevice = *mut libc::c_void;
pub(super) type NvmlEventSet = *mut libc::c_void;
type NvmlInit = unsafe extern "C" fn() -> i32;
type NvmlShutdown = unsafe extern "C" fn() -> i32;
type NvmlDeviceGetCount = unsafe extern "C" fn(*mut libc::c_uint) -> i32;
type NvmlDeviceGetHandleByIndex = unsafe extern "C" fn(libc::c_uint, *mut NvmlDevice) -> i32;
type NvmlDeviceGetUtilizationRates = unsafe extern "C" fn(NvmlDevice, *mut NvmlUtilization) -> i32;
type NvmlDeviceGetMemoryInfo = unsafe extern "C" fn(NvmlDevice, *mut NvmlMemory) -> i32;
type NvmlDeviceGetPowerUsage = unsafe extern "C" fn(NvmlDevice, *mut libc::c_uint) -> i32;
type NvmlDeviceGetTotalEnergyConsumption =
    unsafe extern "C" fn(NvmlDevice, *mut libc::c_ulonglong) -> i32;
type NvmlDeviceGetComputeRunningProcesses =
    unsafe extern "C" fn(NvmlDevice, *mut libc::c_uint, *mut NvmlProcessInfo) -> i32;
type NvmlEventSetCreate = unsafe extern "C" fn(*mut NvmlEventSet) -> i32;
type NvmlDeviceRegisterEvents = unsafe extern "C" fn(NvmlDevice, u64, NvmlEventSet) -> i32;
type NvmlEventSetFree = unsafe extern "C" fn(NvmlEventSet) -> i32;

#[repr(C)]
#[derive(Default)]
pub(super) struct NvmlUtilization {
    pub(super) gpu: libc::c_uint,
    pub(super) memory: libc::c_uint,
}

#[repr(C)]
#[derive(Default)]
pub(super) struct NvmlMemory {
    pub(super) total: libc::c_ulonglong,
    pub(super) free: libc::c_ulonglong,
    pub(super) used: libc::c_ulonglong,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub(super) struct NvmlProcessInfo {
    pub(super) pid: libc::c_uint,
    pub(super) used_gpu_memory: libc::c_ulonglong,
    pub(super) gpu_instance_id: libc::c_uint,
    pub(super) compute_instance_id: libc::c_uint,
}

struct NvmlSymbols {
    shutdown: NvmlShutdown,
    device_get_count: NvmlDeviceGetCount,
    device_get_handle_by_index: NvmlDeviceGetHandleByIndex,
    device_get_utilization_rates: Option<NvmlDeviceGetUtilizationRates>,
    device_get_memory_info: Option<NvmlDeviceGetMemoryInfo>,
    device_get_power_usage: Option<NvmlDeviceGetPowerUsage>,
    device_get_total_energy_consumption: Option<NvmlDeviceGetTotalEnergyConsumption>,
    device_get_compute_running_processes: Option<NvmlDeviceGetComputeRunningProcesses>,
    event_set_create: Option<NvmlEventSetCreate>,
    device_register_events: Option<NvmlDeviceRegisterEvents>,
    event_set_free: Option<NvmlEventSetFree>,
}

#[cfg(unix)]
pub(super) fn probe_nvml() -> (NvmlCapability, Option<NvmlMeasurement>) {
    probe_nvml_with_loader(&UnixDynamicLibraryLoader)
}

#[cfg(not(unix))]
pub(super) fn probe_nvml() -> (NvmlCapability, Option<NvmlMeasurement>) {
    probe_nvml_with_loader(&UnsupportedDynamicLibraryLoader)
}

pub(super) fn probe_nvml_with_loader(
    loader: &dyn DynamicLibraryLoader,
) -> (NvmlCapability, Option<NvmlMeasurement>) {
    let library_name = CString::new(NVML_LIBRARY_NAME).expect("static library name");
    let library = match loader.open(&library_name) {
        Ok(library) => library,
        Err(err) => {
            return (
                NvmlCapability {
                    available: false,
                    library: NVML_LIBRARY_NAME.to_string(),
                    device_count: None,
                    supported_event_mask: None,
                    supported_event_names: Vec::new(),
                    note: Some(format!("failed to load NVML dynamically: {err}")),
                },
                None,
            );
        }
    };

    // SAFETY: `nvmlInit_v2` has C ABI `extern "C" fn() -> i32`, matching `NvmlInit`.
    let init: NvmlInit = match unsafe { load_required_symbol(library.as_ref(), "nvmlInit_v2") } {
        Ok(symbol) => symbol,
        Err(err) => {
            return (
                nvml_unavailable(format!("failed to load required NVML symbol: {err}")),
                None,
            );
        }
    };
    let symbols = match load_nvml_symbols(library.as_ref()) {
        Ok(symbols) => symbols,
        Err(err) => return (nvml_unavailable(err), None),
    };

    // SAFETY: `init` is the resolved `nvmlInit_v2` function pointer from the
    // loaded `library`, which remains alive for the rest of this function.
    let init_rc = unsafe { init() };
    if init_rc != NVML_SUCCESS {
        return (
            nvml_unavailable(format!("nvmlInit_v2 returned {init_rc}")),
            None,
        );
    }

    let outcome = probe_initialized_nvml(&symbols);
    // SAFETY: `nvmlInit_v2` succeeded above; `nvmlShutdown` balances it once
    // before `library` is dropped.
    unsafe {
        (symbols.shutdown)();
    }
    outcome
}

fn load_nvml_symbols(library: &dyn DynamicLibrary) -> std::result::Result<NvmlSymbols, String> {
    // SAFETY: each requested symbol name is paired with its exact NVML C ABI
    // function pointer type (`Nvml*`), and `library` outlives `NvmlSymbols`.
    unsafe {
        Ok(NvmlSymbols {
            shutdown: load_required_symbol(library, "nvmlShutdown")?,
            device_get_count: load_required_symbol(library, "nvmlDeviceGetCount_v2")?,
            device_get_handle_by_index: load_required_symbol(
                library,
                "nvmlDeviceGetHandleByIndex_v2",
            )?,
            device_get_utilization_rates: load_optional_symbol(
                library,
                "nvmlDeviceGetUtilizationRates",
            ),
            device_get_memory_info: load_optional_symbol(library, "nvmlDeviceGetMemoryInfo"),
            device_get_power_usage: load_optional_symbol(library, "nvmlDeviceGetPowerUsage"),
            device_get_total_energy_consumption: load_optional_symbol(
                library,
                "nvmlDeviceGetTotalEnergyConsumption",
            ),
            device_get_compute_running_processes: load_optional_symbol(
                library,
                "nvmlDeviceGetComputeRunningProcesses_v3",
            )
            .or_else(|| load_optional_symbol(library, "nvmlDeviceGetComputeRunningProcesses")),
            event_set_create: load_optional_symbol(library, "nvmlEventSetCreate"),
            device_register_events: load_optional_symbol(library, "nvmlDeviceRegisterEvents"),
            event_set_free: load_optional_symbol(library, "nvmlEventSetFree"),
        })
    }
}

/// # Safety
/// `T` must be a C-ABI function pointer type with the same size as `*mut c_void`
/// whose signature matches the exported symbol `name` in `library`, and the
/// returned pointer must not be called after `library` is dropped.
unsafe fn load_required_symbol<T: Copy>(
    library: &dyn DynamicLibrary,
    name: &str,
) -> std::result::Result<T, String> {
    assert_eq!(
        std::mem::size_of::<T>(),
        std::mem::size_of::<*mut libc::c_void>()
    );
    // SAFETY: caller guarantees `library` is live and `name` corresponds to `T`.
    let symbol = unsafe { library.symbol(name)? };
    // SAFETY: `symbol` is a non-null symbol address returned by `dlsym`, and the
    // caller guarantees its ABI matches function-pointer type `T` (same pointer size).
    Ok(unsafe { std::mem::transmute_copy::<*mut libc::c_void, T>(&symbol) })
}

/// # Safety
/// Same requirements as [`load_required_symbol`].
unsafe fn load_optional_symbol<T: Copy>(library: &dyn DynamicLibrary, name: &str) -> Option<T> {
    // SAFETY: delegates to `load_required_symbol` under identical caller invariants.
    unsafe { load_required_symbol(library, name) }.ok()
}

fn probe_initialized_nvml(symbols: &NvmlSymbols) -> (NvmlCapability, Option<NvmlMeasurement>) {
    let mut count = 0_u32;
    // SAFETY: NVML is initialized and `&mut count` is a valid writable `c_uint` out-pointer.
    let count_rc = unsafe { (symbols.device_get_count)(&mut count) };
    if count_rc != NVML_SUCCESS {
        return (
            nvml_unavailable(format!("nvmlDeviceGetCount_v2 returned {count_rc}")),
            None,
        );
    }

    let mut devices = Vec::new();
    let mut supported_event_mask = 0_u64;
    let mut supported_event_names = Vec::new();
    for index in 0..count {
        let mut handle = std::ptr::null_mut();
        // SAFETY: NVML is initialized, `index < count`, and `&mut handle` is a
        // valid writable out-pointer for an opaque `nvmlDevice_t`.
        let handle_rc = unsafe { (symbols.device_get_handle_by_index)(index, &mut handle) };
        if handle_rc != NVML_SUCCESS {
            devices.push(NvmlDeviceMeasurement {
                index,
                utilization_gpu_percent: None,
                utilization_memory_percent: None,
                memory_used_bytes: None,
                memory_total_bytes: None,
                power_draw_mw: None,
                total_energy_consumption_mj: None,
                process_count: None,
                note: Some(format!(
                    "nvmlDeviceGetHandleByIndex_v2 returned {handle_rc}"
                )),
            });
            continue;
        }
        devices.push(probe_nvml_device(symbols, index, handle));
        let supported = probe_nvml_event_mask(symbols, handle);
        supported_event_mask |= supported;
    }
    for (name, mask) in nvml_event_candidates() {
        if supported_event_mask & mask != 0 {
            supported_event_names.push(name.to_string());
        }
    }

    (
        NvmlCapability {
            available: true,
            library: NVML_LIBRARY_NAME.to_string(),
            device_count: Some(count),
            supported_event_mask: Some(supported_event_mask),
            supported_event_names,
            note: Some(
                "NVML utilization, memory, and power are query-style metrics; event support is probed separately"
                    .to_string(),
            ),
        },
        Some(NvmlMeasurement { devices }),
    )
}

fn probe_nvml_device(
    symbols: &NvmlSymbols,
    index: u32,
    handle: NvmlDevice,
) -> NvmlDeviceMeasurement {
    let mut note = Vec::new();
    let mut utilization_gpu_percent = None;
    let mut utilization_memory_percent = None;
    if let Some(get_utilization) = symbols.device_get_utilization_rates {
        let mut utilization = NvmlUtilization::default();
        // SAFETY: `handle` is a valid NVML device handle and `&mut utilization`
        // points to an initialized `#[repr(C)]` `NvmlUtilization` struct.
        let rc = unsafe { get_utilization(handle, &mut utilization) };
        if rc == NVML_SUCCESS {
            utilization_gpu_percent = Some(utilization.gpu);
            utilization_memory_percent = Some(utilization.memory);
        } else {
            note.push(format!("nvmlDeviceGetUtilizationRates returned {rc}"));
        }
    }

    let mut memory_used_bytes = None;
    let mut memory_total_bytes = None;
    if let Some(get_memory) = symbols.device_get_memory_info {
        let mut memory = NvmlMemory::default();
        // SAFETY: `handle` is a valid NVML device handle and `&mut memory`
        // points to an initialized `#[repr(C)]` `NvmlMemory` struct.
        let rc = unsafe { get_memory(handle, &mut memory) };
        if rc == NVML_SUCCESS {
            memory_used_bytes = Some(memory.used);
            memory_total_bytes = Some(memory.total);
        } else {
            note.push(format!("nvmlDeviceGetMemoryInfo returned {rc}"));
        }
    }

    let mut power_draw_mw = None;
    if let Some(get_power) = symbols.device_get_power_usage {
        let mut power = 0_u32;
        // SAFETY: `handle` is a valid NVML device handle and `&mut power` is a
        // valid writable `c_uint` out-pointer.
        let rc = unsafe { get_power(handle, &mut power) };
        if rc == NVML_SUCCESS {
            power_draw_mw = Some(power);
        } else {
            note.push(format!("nvmlDeviceGetPowerUsage returned {rc}"));
        }
    }

    let mut total_energy_consumption_mj = None;
    if let Some(get_energy) = symbols.device_get_total_energy_consumption {
        let mut energy = 0_u64;
        // SAFETY: `handle` is a valid NVML device handle and `&mut energy` is a
        // valid writable `c_ulonglong` out-pointer.
        let rc = unsafe { get_energy(handle, &mut energy) };
        if rc == NVML_SUCCESS {
            total_energy_consumption_mj = Some(energy);
        } else {
            note.push(format!("nvmlDeviceGetTotalEnergyConsumption returned {rc}"));
        }
    }

    let process_count = symbols
        .device_get_compute_running_processes
        .and_then(|get_processes| probe_nvml_process_count(get_processes, handle, &mut note));

    NvmlDeviceMeasurement {
        index,
        utilization_gpu_percent,
        utilization_memory_percent,
        memory_used_bytes,
        memory_total_bytes,
        power_draw_mw,
        total_energy_consumption_mj,
        process_count,
        note: (!note.is_empty()).then(|| note.join("; ")),
    }
}

pub(super) fn probe_nvml_process_count(
    get_processes: NvmlDeviceGetComputeRunningProcesses,
    handle: NvmlDevice,
    note: &mut Vec<String>,
) -> Option<u32> {
    let mut count = 0_u32;
    // SAFETY: per NVML API, passing `count = 0` and a NULL buffer queries the
    // required process-array length without dereferencing the buffer pointer.
    let first_rc = unsafe { get_processes(handle, &mut count, std::ptr::null_mut()) };
    if first_rc == NVML_SUCCESS {
        return Some(count);
    }
    if first_rc != NVML_ERROR_INSUFFICIENT_SIZE {
        note.push(format!(
            "nvmlDeviceGetComputeRunningProcesses returned {first_rc}"
        ));
        return None;
    }
    if count == 0 {
        return Some(0);
    }
    let mut processes = vec![NvmlProcessInfo::default(); count as usize];
    // SAFETY: `processes` holds `count` initialized `NvmlProcessInfo` slots so
    // NVML can write at most `count` entries into `processes.as_mut_ptr()`.
    let second_rc = unsafe { get_processes(handle, &mut count, processes.as_mut_ptr()) };
    if second_rc == NVML_SUCCESS || second_rc == NVML_ERROR_INSUFFICIENT_SIZE {
        Some(count)
    } else {
        note.push(format!(
            "nvmlDeviceGetComputeRunningProcesses returned {second_rc}"
        ));
        None
    }
}

fn probe_nvml_event_mask(symbols: &NvmlSymbols, handle: NvmlDevice) -> u64 {
    let (Some(create), Some(register), Some(free)) = (
        symbols.event_set_create,
        symbols.device_register_events,
        symbols.event_set_free,
    ) else {
        return 0;
    };

    let mut supported = 0_u64;
    for (_, mask) in nvml_event_candidates() {
        let mut event_set = std::ptr::null_mut();
        // SAFETY: NVML is initialized and `&mut event_set` is a valid out-pointer.
        let create_rc = unsafe { create(&mut event_set) };
        if create_rc != NVML_SUCCESS || event_set.is_null() {
            continue;
        }
        // SAFETY: `handle` and `event_set` are live NVML handles for this call.
        let register_rc = unsafe { register(handle, mask, event_set) };
        // SAFETY: `event_set` was created by `nvmlEventSetCreate` above and is
        // freed exactly once here.
        unsafe {
            free(event_set);
        }
        if register_rc == NVML_SUCCESS {
            supported |= mask;
        }
    }
    supported
}

fn nvml_event_candidates() -> [(&'static str, u64); 7] {
    [
        ("single_bit_ecc_error", NVML_EVENT_TYPE_SINGLE_BIT_ECC_ERROR),
        ("double_bit_ecc_error", NVML_EVENT_TYPE_DOUBLE_BIT_ECC_ERROR),
        ("pstate", NVML_EVENT_TYPE_PSTATE),
        ("xid_critical_error", NVML_EVENT_TYPE_XID_CRITICAL_ERROR),
        ("clock", NVML_EVENT_TYPE_CLOCK),
        ("power_source_change", NVML_EVENT_TYPE_POWER_SOURCE_CHANGE),
        ("clock_change", NVML_EVENT_TYPE_CLOCK_CHANGE),
    ]
}

fn nvml_unavailable(note: String) -> NvmlCapability {
    NvmlCapability {
        available: false,
        library: NVML_LIBRARY_NAME.to_string(),
        device_count: None,
        supported_event_mask: None,
        supported_event_names: Vec::new(),
        note: Some(note),
    }
}

const NVIDIA_SMI_PROBE_TIMEOUT: Duration = Duration::from_secs(10);

pub(super) fn measure_nvidia_smi_once() -> NvidiaSmiComparison {
    measure_nvidia_smi_command("nvidia-smi", NVIDIA_SMI_PROBE_TIMEOUT)
}

pub(super) fn measure_nvidia_smi_command(binary: &str, timeout: Duration) -> NvidiaSmiComparison {
    let started = Instant::now();
    let mut command = Command::new(binary);
    command.args([
        "--query-gpu=index,utilization.gpu,memory.used,power.draw",
        "--format=csv,noheader,nounits",
    ]);
    match crate::process_probe::run(
        &mut command,
        "nvidia-smi",
        crate::process_probe::ProbeOptions {
            timeout,
            ..crate::process_probe::ProbeOptions::default()
        },
    ) {
        Ok(output) => NvidiaSmiComparison {
            available: output.status.success(),
            elapsed_ns: Some(started.elapsed().as_nanos()),
            status: output.status.code(),
            note: (!output.status.success()).then(|| {
                let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
                let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
                if stderr.is_empty() { stdout } else { stderr }
            }),
        },
        Err(err) => NvidiaSmiComparison {
            available: false,
            elapsed_ns: Some(started.elapsed().as_nanos()),
            status: None,
            note: Some(format!("failed to execute nvidia-smi: {}", err.detail())),
        },
    }
}
