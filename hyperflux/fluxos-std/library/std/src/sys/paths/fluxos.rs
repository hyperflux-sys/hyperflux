use crate::ffi::{OsStr, OsString};
use crate::marker::PhantomData;
use crate::path::{Path, PathBuf};
use crate::sys::pal::unsupported_operation;
use crate::{fmt, io};

/// A VM runs one program, whose working directory is always the root.
pub fn getcwd() -> io::Result<PathBuf> {
    Ok(PathBuf::from("/"))
}

pub fn chdir(_: &Path) -> io::Result<()> {
    Err(unsupported_operation!(
        fluxos_unsupported_env_set_current_dir
    ))
}

pub struct SplitPaths<'a>(!, PhantomData<&'a ()>);

pub fn split_paths(_unparsed: &OsStr) -> SplitPaths<'_> {
    let error = unsupported_operation!(fluxos_unsupported_env_split_paths);
    panic!("cannot split a list of paths: {error}")
}

impl<'a> Iterator for SplitPaths<'a> {
    type Item = PathBuf;
    fn next(&mut self) -> Option<PathBuf> {
        self.0
    }
}

#[derive(Debug)]
pub struct JoinPathsError;

pub fn join_paths<I, T>(_paths: I) -> Result<OsString, JoinPathsError>
where
    I: Iterator<Item = T>,
    T: AsRef<OsStr>,
{
    let _ = unsupported_operation!(fluxos_unsupported_env_join_paths);
    Err(JoinPathsError)
}

impl fmt::Display for JoinPathsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        "FluxOS has no lists of paths".fmt(f)
    }
}

impl crate::error::Error for JoinPathsError {}

pub fn current_exe() -> io::Result<PathBuf> {
    Err(unsupported_operation!(fluxos_unsupported_env_current_exe))
}

pub fn temp_dir() -> PathBuf {
    let error = unsupported_operation!(fluxos_unsupported_env_temp_dir);
    panic!("no directory for temporary files: {error}")
}

pub fn home_dir() -> Option<PathBuf> {
    None
}
