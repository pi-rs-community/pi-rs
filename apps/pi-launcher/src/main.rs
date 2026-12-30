//! Thin zero-workspace-dependency native `pi` launcher (~50-150 KB).
//!
//! Resolves the single shared `pi-napi.<platform>.node` (or development `libpi_napi.*`)
//! dynamic library, loads it with `dlopen` / `LoadLibraryW`, and invokes its exported C
//! entrypoint `pi_rs_native_main(argc, argv)` directly — eliminating both Node boot overhead
//! on non-JS coding runs and duplicate 50+ MB Rust binaries on disk.

use std::ffi::{CString, c_char, c_int};
use std::path::{Path, PathBuf};

type PiNativeMainFn = unsafe extern "C" fn(c_int, *const *const c_char) -> c_int;

fn platform_napi_filename() -> &'static str {
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    {
        "pi-napi.darwin-arm64.node"
    }
    #[cfg(all(target_os = "macos", target_arch = "x86_64"))]
    {
        "pi-napi.darwin-x64.node"
    }
    #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
    {
        "pi-napi.linux-arm64-gnu.node"
    }
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    {
        "pi-napi.linux-x64-gnu.node"
    }
    #[cfg(all(target_os = "windows", target_arch = "aarch64"))]
    {
        "pi-napi.win32-arm64-msvc.node"
    }
    #[cfg(all(target_os = "windows", target_arch = "x86_64"))]
    {
        "pi-napi.win32-x64-msvc.node"
    }
}

fn dev_library_filename() -> &'static str {
    #[cfg(target_os = "macos")]
    {
        "libpi_napi.dylib"
    }
    #[cfg(target_os = "windows")]
    {
        "pi_napi.dll"
    }
    #[cfg(all(not(target_os = "macos"), not(target_os = "windows")))]
    {
        "libpi_napi.so"
    }
}

fn resolve_core_library() -> Result<PathBuf, String> {
    if let Some(override_path) = std::env::var_os("PI_RS_NATIVE_BINDING") {
        let p = PathBuf::from(override_path);
        if !p.as_os_str().is_empty() {
            if p.is_file() {
                return Ok(p);
            }
            return Err(format!(
                "PI_RS_NATIVE_BINDING does not exist: {}",
                p.display()
            ));
        }
    }

    let napi_file = platform_napi_filename();
    let dev_file = dev_library_filename();
    let mut checked = Vec::new();

    if let Ok(raw_exe) = std::env::current_exe() {
        let mut exe_dirs = Vec::new();
        if let Ok(canon) = std::fs::canonicalize(&raw_exe)
            && let Some(dir) = canon.parent()
        {
            exe_dirs.push(dir.to_path_buf());
        }
        if let Some(dir) = raw_exe.parent() {
            let p = dir.to_path_buf();
            if !exe_dirs.contains(&p) {
                exe_dirs.push(p);
            }
        }

        for dir in exe_dirs {
            let candidates = [
                dir.join(napi_file),
                dir.join("../lib/pi").join(napi_file),
                dir.join("../packages/pi").join(napi_file),
                dir.join(dev_file),
                dir.join("../lib/pi").join(dev_file),
                dir.join("../../packages/pi").join(napi_file),
                dir.join("../release").join(dev_file),
                dir.join("../debug").join(dev_file),
            ];
            for candidate in candidates {
                if candidate.is_file() {
                    return Ok(std::fs::canonicalize(&candidate).unwrap_or(candidate));
                }
                checked.push(candidate);
            }
        }
    }

    let list = checked
        .iter()
        .map(|p| format!("  {}", p.display()))
        .collect::<Vec<_>>()
        .join("\n");
    Err(format!(
        "cannot locate `{napi_file}` core library (set PI_RS_NATIVE_BINDING or reinstall via ./scripts/install-local-pi.sh).\nChecked:\n{list}"
    ))
}

#[cfg(unix)]
fn invoke_native_main(lib_path: &Path, c_args: &[CString]) -> Result<c_int, String> {
    use std::ffi::CStr;
    use std::os::unix::ffi::OsStrExt;

    let c_lib = CString::new(lib_path.as_os_str().as_bytes())
        .map_err(|_| format!("library path contains interior NUL: {}", lib_path.display()))?;
    // SAFETY: `c_lib` is a valid NUL-terminated path; RTLD_LOCAL avoids symbol collisions.
    let handle = unsafe { libc::dlopen(c_lib.as_ptr(), libc::RTLD_NOW | libc::RTLD_LOCAL) };
    if handle.is_null() {
        // SAFETY: `dlerror()` returns a thread-local C string describing the last dlopen error.
        let err_msg = unsafe {
            let ptr = libc::dlerror();
            if ptr.is_null() {
                "unknown dlopen error".to_string()
            } else {
                CStr::from_ptr(ptr).to_string_lossy().into_owned()
            }
        };
        return Err(format!(
            "failed to load `{}`: {err_msg}",
            lib_path.display()
        ));
    }

    let sym_name = c"pi_rs_native_main";
    // SAFETY: `handle` is non-null from `dlopen`; symbol name is valid CStr.
    let sym = unsafe { libc::dlsym(handle, sym_name.as_ptr()) };
    if sym.is_null() {
        return Err(format!(
            "core library `{}` does not export `pi_rs_native_main`",
            lib_path.display()
        ));
    }

    // SAFETY: `pi_rs_native_main` has the exact `PiNativeMainFn` C ABI signature.
    let entry: PiNativeMainFn = unsafe { std::mem::transmute(sym) };
    let mut ptrs: Vec<*const c_char> = c_args.iter().map(|s| s.as_ptr()).collect();
    ptrs.push(std::ptr::null());
    // SAFETY: `ptrs` holds `c_args.len()` valid NUL-terminated C strings.
    let code = unsafe { entry(c_args.len() as c_int, ptrs.as_ptr()) };
    Ok(code)
}

#[cfg(windows)]
fn invoke_native_main(lib_path: &Path, c_args: &[CString]) -> Result<c_int, String> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::System::LibraryLoader::{GetProcAddress, LoadLibraryW};

    let wide: Vec<u16> = lib_path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    // SAFETY: `wide` is NUL-terminated UTF-16.
    let handle = unsafe { LoadLibraryW(wide.as_ptr()) };
    if handle.is_null() {
        return Err(format!(
            "LoadLibraryW failed for `{}`: {}",
            lib_path.display(),
            std::io::Error::last_os_error()
        ));
    }
    // SAFETY: `handle` is valid; symbol name is NUL-terminated ASCII.
    let sym = unsafe { GetProcAddress(handle, b"pi_rs_native_main\0".as_ptr()) };
    let Some(sym) = sym else {
        return Err(format!(
            "core library `{}` does not export `pi_rs_native_main`",
            lib_path.display()
        ));
    };
    // SAFETY: `pi_rs_native_main` matches `PiNativeMainFn`.
    let entry: PiNativeMainFn = unsafe { std::mem::transmute(sym) };
    let mut ptrs: Vec<*const c_char> = c_args.iter().map(|s| s.as_ptr()).collect();
    ptrs.push(std::ptr::null());
    // SAFETY: `ptrs` holds `c_args.len()` valid NUL-terminated C strings.
    let code = unsafe { entry(c_args.len() as c_int, ptrs.as_ptr()) };
    Ok(code)
}

fn main() {
    let lib_path = match resolve_core_library() {
        Ok(p) => p,
        Err(err) => {
            eprintln!("pi: {err}");
            std::process::exit(1);
        }
    };

    // Propagate the resolved library path so any on-demand `exec node pi.js` handoff
    // loads the exact same core library without re-probing.
    if std::env::var_os("PI_RS_NATIVE_BINDING").is_none_or(|v| v.is_empty()) {
        // SAFETY: Single-threaded launcher prior to spawning any threads or loading the library.
        unsafe {
            std::env::set_var("PI_RS_NATIVE_BINDING", &lib_path);
        }
    }

    let c_args: Vec<CString> = std::env::args_os()
        .map(|arg| {
            let text = arg.to_string_lossy();
            CString::new(text.as_bytes()).unwrap_or_else(|_| {
                let sanitized: Vec<u8> = text
                    .as_bytes()
                    .iter()
                    .copied()
                    .filter(|&b| b != 0)
                    .collect();
                CString::new(sanitized).unwrap()
            })
        })
        .collect();

    match invoke_native_main(&lib_path, &c_args) {
        Ok(0) => {}
        Ok(code) => std::process::exit(code),
        Err(err) => {
            eprintln!("pi: {err}");
            std::process::exit(1);
        }
    }
}
