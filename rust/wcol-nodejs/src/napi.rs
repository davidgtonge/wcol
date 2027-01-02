//! Node-API behind a safe surface: every `unsafe` of the crate is here.
//!
//! Node.js calls what is here on one JavaScript thread for each environment, the process's main
//! thread or a worker's, and an environment's values stay on its thread. Only a [`Callback`]
//! leaves it. Two things keep that sound that no type says:
//! - `nodejs/` is the only code that loads the add-on, and gives [`Call::held`] nothing but what
//!   the add-on returned;
//! - a query's thread has ended before its environment has ([`leave`]).

#![expect(unsafe_code, reason = "Node-API is a C interface")]

use std::any::{type_name, Any};
use std::cell::Cell;
use std::ffi::{c_char, c_void};
use std::mem::MaybeUninit;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr::null_mut;
use std::sync::{Arc, Once};
use std::thread::{Builder, JoinHandle};

use napi_sys::{self as sys, napi_callback_info, napi_env, napi_value};
use wcol::package::{code, PANICKED};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::gate::Gate;

/// A value for JavaScript.
pub enum Js {
    Undefined,
    Number(f64),
    Text(String),
    /// An `ArrayBuffer` over these numbers where they are.
    Numbers(Numbers),
    /// An array.
    List(Vec<Js>),
    /// What JavaScript can only give back ([`Call::held`]), dropped once it is garbage.
    Held(Box<dyn Any + Send>),
}

impl From<&str> for Js {
    fn from(text: &str) -> Self {
        Self::Text(text.to_string())
    }
}

/// Numbers an `ArrayBuffer` can hold: a vector of plain values, of each type an answer has.
pub enum Numbers {
    U8(Vec<u8>),
    I32(Vec<i32>),
    U32(Vec<u32>),
    I64(Vec<i64>),
    F64(Vec<f64>),
}

macro_rules! numbers {
    ($($of:ident($plain:ty)),*) => {
        impl Numbers {
            /// Where its values are, which stays so while it lives, and how many bytes they
            /// take.
            fn span(&mut self) -> (*mut c_void, usize) {
                match self {
                    $(Self::$of(values) => {
                        (values.as_mut_ptr().cast(), size_of_val(values.as_slice()))
                    })*
                }
            }

            /// The vector it is, for a test to read back.
            #[cfg(test)]
            fn vector(&self) -> &dyn Any {
                match self {
                    $(Self::$of(values) => values,)*
                }
            }
        }
        $(
            impl From<Vec<$plain>> for Js {
                fn from(values: Vec<$plain>) -> Self {
                    Self::Numbers(Numbers::$of(values))
                }
            }
        )*
    };
}
numbers!(U8(u8), I32(i32), U32(u32), I64(i64), F64(f64));

/// What a test reads back of a value, which is the wrong test if the value is another.
#[cfg(test)]
impl Js {
    pub fn text(&self) -> &str {
        match self {
            Self::Text(text) => text,
            _ => panic!("not a text"),
        }
    }

    pub fn number(&self) -> f64 {
        match self {
            Self::Number(number) => *number,
            _ => panic!("not a number"),
        }
    }

    pub fn numbers<T: 'static>(&self) -> &[T] {
        let Self::Numbers(numbers) = self else {
            panic!("not numbers");
        };
        let numbers = numbers.vector();
        numbers.downcast_ref::<Vec<T>>().expect("numbers of T")
    }
}

/// An exported function. What it fails with is thrown with its class as the error's `code`
/// ([`code`]), as a query's failure has: a failure of Node-API or of what `nodejs/` passed is a
/// bug, as any error nobody classed.
pub type Function = fn(&Call) -> WcolResult<Js>;

/// One call of an exported function.
pub struct Call {
    env: napi_env,
    args: [napi_value; 3],
}

impl Call {
    /// Argument `at`, a string.
    pub fn text(&self, at: usize) -> WcolResult<String> {
        let (env, value) = (self.env, self.args[at]);
        let read = |to: *mut c_char, room| {
            // SAFETY: `env` and `value` are this call's; `to` is null, or has `room` bytes.
            given("a string", |length| unsafe {
                sys::napi_get_value_string_utf8(env, value, to, room, length)
            })
        };
        // Its bytes, and the NUL Node-API ends them with.
        let mut bytes = vec![0u8; read(null_mut(), 0)? + 1];
        let length = read(bytes.as_mut_ptr().cast(), bytes.len())?;
        bytes.truncate(length);
        String::from_utf8(bytes).map_err(|err| err.to_string().into())
    }

    /// Argument `at`, a [`Js::Held`] of a `T`.
    pub fn held<T: 'static>(&self, at: usize) -> WcolResult<&T> {
        // SAFETY: `events.js` passes what `external` made, which lives while JavaScript holds it,
        // as this call's arguments do.
        let held = unsafe {
            let (env, value) = (self.env, self.args[at]);
            let held = |to| sys::napi_get_value_external(env, value, to);
            &*given("a held value", held)?.cast::<Box<dyn Any + Send>>()
        };
        let other = || format!("argument {at} is not a {}", type_name::<T>()).into();
        held.downcast_ref().ok_or_else(other)
    }

    /// Run `work` on a thread of its own, giving it argument `at`, a function, to call. `gate`
    /// ends it early, should the environment end before it does; work with none runs to its end.
    pub fn spawn(
        &self,
        at: usize,
        gate: Option<&Arc<Gate>>,
        work: impl FnOnce(Callback) + Send + 'static,
    ) -> WcolResult<()> {
        let env = self.env;
        // SAFETY: `env` is this call's.
        let name = unsafe { text(env, "wcol".into())? };
        let running = Box::into_raw(Box::new(Running {
            env,
            gate: gate.cloned(),
            thread: Cell::new(None),
        }));
        // SAFETY: `running` lives until `ended` frees it: the function calls that once, when its
        // last holder, the `Callback`, has let it go and every call of it is done. `spawn`
        // drops `work`, and the `Callback` in it, if it cannot start a thread. Only JavaScript's
        // thread reads or writes `running`: here, in `leave` and in `ended`.
        unsafe {
            let function = given("a callback", |to| {
                sys::napi_create_threadsafe_function(
                    env,
                    self.args[at],
                    null_mut(),
                    name,
                    0,
                    1,
                    running.cast(),
                    Some(ended),
                    null_mut(),
                    Some(deliver),
                    to,
                )
            })
            .inspect_err(|_| drop(Box::from_raw(running)))?;
            // `events.js` keeps the process up while it waits for an event, and only then.
            sys::napi_unref_threadsafe_function(env, function);
            sys::napi_add_env_cleanup_hook(env, Some(leave), running.cast());
            let callback = Callback(function);
            let thread = Builder::new().spawn(move || work(callback));
            // The machine has no thread to give, which it may have later.
            let thread = thread.map_err(|err| {
                WcolError::new(ErrorClass::Retryable, format!("start a thread: {err}"))
            })?;
            (*running).thread.set(Some(thread));
        }
        Ok(())
    }
}

/// A JavaScript function that the thread holding this may call.
pub struct Callback(sys::napi_threadsafe_function);

// SAFETY: a thread-safe function is made to be called and released from any thread.
unsafe impl Send for Callback {}
// SAFETY: as above.
unsafe impl Sync for Callback {}

impl Callback {
    /// Call it with `args` once JavaScript's thread is free, after the calls before this one.
    pub fn call(&self, args: Vec<Js>)
    where
        Js: Send,
    {
        let args = Box::into_raw(Box::new(args));
        // SAFETY: `deliver` takes the box back, on JavaScript's thread, which `Js` may go to,
        // unless the call was not queued.
        unsafe {
            let mode = sys::ThreadsafeFunctionCallMode::nonblocking;
            if sys::napi_call_threadsafe_function(self.0, args.cast(), mode) != sys::Status::napi_ok
            {
                drop(Box::from_raw(args));
            }
        }
    }
}

impl Drop for Callback {
    fn drop(&mut self) {
        // SAFETY: this is the function's one holder, and does not call it again.
        unsafe {
            let mode = sys::ThreadsafeFunctionReleaseMode::release;
            sys::napi_release_threadsafe_function(self.0, mode);
        }
    }
}

/// A query's thread, as its environment holds it.
struct Running {
    env: napi_env,
    gate: Option<Arc<Gate>>,
    thread: Cell<Option<JoinHandle<()>>>,
}

impl Running {
    fn join(&self) {
        // A panic was told as the query's error.
        let _ = self.thread.take().map(JoinHandle::join);
    }
}

/// The environment ends, as at `process.exit`: end the query first. Node.js runs these hooks last
/// one first, so the function the query calls is still there.
unsafe extern "C" fn leave(running: *mut c_void) {
    // SAFETY: `ended` frees it, and removes this hook first.
    let running = unsafe { &*running.cast::<Running>() };
    if let Some(gate) = &running.gate {
        gate.stop();
    }
    running.join();
}

/// The query has let its function go, and its thread has nothing left to do but end.
unsafe extern "C" fn ended(_: napi_env, running: *mut c_void, _: *mut c_void) {
    // SAFETY: made by `spawn`, and called once.
    unsafe {
        let env = (*running.cast::<Running>()).env;
        sys::napi_remove_env_cleanup_hook(env, Some(leave), running);
        Box::from_raw(running.cast::<Running>()).join();
    }
}

/// Call `function` with the arguments boxed in `args`, on JavaScript's thread.
unsafe extern "C" fn deliver(
    env: napi_env,
    function: napi_value,
    _: *mut c_void,
    args: *mut c_void,
) {
    // SAFETY: boxed by `Callback::call`, and given here once.
    let args = unsafe { Box::from_raw(args.cast::<Vec<Js>>()) };
    // An environment that is ending only gives them back.
    if env.is_null() {
        return;
    }
    // SAFETY: Node.js calls this with a scope for the values it makes.
    unsafe {
        let made: Result<Vec<napi_value>, String> =
            args.into_iter().map(|value| js(env, value)).collect();
        // An event of no known name is an error (`events.js`): why this one could not be made.
        let args = made.or_else(|why| Ok::<_, String>(vec![text(env, why)?]));
        let this = given("undefined", |to| sys::napi_get_undefined(env, to));
        if let (Ok(args), Ok(this)) = (args, this) {
            sys::napi_call_function(env, this, function, args.len(), args.as_ptr(), null_mut());
        }
    }
}

/// `call`'s result, `what` of which it writes to where it is told.
fn given<T>(what: &str, call: impl FnOnce(*mut T) -> sys::napi_status) -> Result<T, String> {
    let mut result = MaybeUninit::uninit();
    done(what, call(result.as_mut_ptr()))?;
    // SAFETY: Node-API writes the result of a call that it says is done.
    Ok(unsafe { result.assume_init() })
}

/// Whether a call that was to give `what` did, by its `status`.
fn done(what: &str, status: sys::napi_status) -> Result<(), String> {
    match status {
        sys::Status::napi_ok => Ok(()),
        status => Err(format!("Node-API did not give {what}: status {status}")),
    }
}

/// # Safety
/// On the thread of `env`, in a scope for values.
unsafe fn js(env: napi_env, value: Js) -> Result<napi_value, String> {
    // SAFETY: the caller's.
    unsafe {
        match value {
            Js::Undefined => given("undefined", |to| sys::napi_get_undefined(env, to)),
            Js::Number(value) => given("a number", |to| sys::napi_create_double(env, value, to)),
            Js::Text(value) => text(env, value),
            Js::Numbers(values) => numbers(env, values),
            Js::List(values) => list(env, values),
            Js::Held(held) => external(env, held),
        }
    }
}

/// # Safety
/// As [`js`].
unsafe fn text(env: napi_env, value: String) -> Result<napi_value, String> {
    let (at, length) = (value.as_ptr().cast(), value.len() as isize);
    // SAFETY: the caller's, and `at` has `length` bytes, which are copied.
    given("a string", |to| unsafe {
        match value.is_ascii() {
            true => sys::napi_create_string_latin1(env, at, length, to),
            false => sys::napi_create_string_utf8(env, at, length, to),
        }
    })
}

/// # Safety
/// As [`js`].
unsafe fn numbers(env: napi_env, values: Numbers) -> Result<napi_value, String> {
    // `free` is given the box; the ArrayBuffer's bytes are the vector's own, which do not move.
    let mut values = Box::new(values);
    let (at, bytes) = values.span();
    let values = Box::into_raw(values);
    unsafe extern "C" fn free(_: napi_env, _: *mut c_void, values: *mut c_void) {
        // SAFETY: boxed above, and freed once, when the ArrayBuffer is garbage.
        drop(unsafe { Box::from_raw(values.cast::<Numbers>()) });
    }
    // SAFETY: the caller's; the values stay where they are until `free`.
    unsafe {
        given("an ArrayBuffer", |to| {
            sys::napi_create_external_arraybuffer(env, at, bytes, Some(free), values.cast(), to)
        })
        .inspect_err(|_| drop(Box::from_raw(values)))
    }
}

/// # Safety
/// As [`js`].
unsafe fn list(env: napi_env, values: Vec<Js>) -> Result<napi_value, String> {
    // SAFETY: the caller's.
    unsafe {
        let length = values.len();
        let array = given("an array", |to| {
            sys::napi_create_array_with_length(env, length, to)
        })?;
        for (at, value) in (0..).zip(values) {
            let value = js(env, value)?;
            done(
                "an array's value",
                sys::napi_set_element(env, array, at, value),
            )?;
        }
        Ok(array)
    }
}

/// # Safety
/// As [`js`].
unsafe fn external(env: napi_env, held: Box<dyn Any + Send>) -> Result<napi_value, String> {
    unsafe extern "C" fn free(_: napi_env, held: *mut c_void, _: *mut c_void) {
        // SAFETY: boxed below, and freed once.
        drop(unsafe { Box::from_raw(held.cast::<Box<dyn Any + Send>>()) });
    }
    let held = Box::into_raw(Box::new(held));
    // SAFETY: the caller's; a value Node.js did not take is still this function's to free.
    unsafe {
        given("a held value", |to| {
            sys::napi_create_external(env, held.cast(), Some(free), null_mut(), to)
        })
        .inspect_err(|_| drop(Box::from_raw(held)))
    }
}

/// Every exported function's way in: `data` is the [`Function`].
unsafe extern "C" fn enter(env: napi_env, info: napi_callback_info) -> napi_value {
    let (mut count, mut args, mut data) = (3, [null_mut(); 3], null_mut());
    // SAFETY: Node.js passes the call's own `info`, and `data` as `register` gave it. An argument
    // left out is undefined.
    unsafe {
        let (this, args_at) = (null_mut(), args.as_mut_ptr());
        sys::napi_get_cb_info(env, info, &mut count, args_at, this, &mut data);
        let Some(function) = data.cast::<Function>().as_ref() else {
            return null_mut();
        };
        let ran = catch_unwind(AssertUnwindSafe(|| function(&Call { env, args })));
        let ran = ran.unwrap_or_else(|_| Err(PANICKED.into()));
        let made = ran.and_then(|value| Ok(js(env, value)?));
        made.unwrap_or_else(|why| {
            let code = format!("{}\0", code(why.class()));
            let why = why.as_str().replace('\0', "") + "\0";
            sys::napi_throw_error(env, code.as_ptr().cast(), why.as_ptr().cast());
            null_mut()
        })
    }
}

/// Node.js's way in, once for each environment that loads the add-on.
#[no_mangle]
unsafe extern "C" fn napi_register_module_v1(env: napi_env, exports: napi_value) -> napi_value {
    static NODE: Once = Once::new();
    // SAFETY: the process is Node.js, whose functions these are, and it is never closed.
    NODE.call_once(|| std::mem::forget(unsafe { sys::setup() }));
    for (name, function) in crate::FUNCTIONS {
        let (name, length) = (name.as_ptr().cast::<c_char>(), name.len() as isize);
        let data = (function as *const Function).cast_mut().cast();
        // SAFETY: the caller's; `enter` only reads the `Function`, which is static.
        unsafe {
            let made = given("a function", |to| {
                sys::napi_create_function(env, name, length, Some(enter), data, to)
            });
            if let Ok(made) = made {
                let mut key = null_mut();
                sys::napi_create_string_latin1(env, name, length, &mut key);
                sys::napi_set_property(env, exports, key, made);
            }
        }
    }
    exports
}
