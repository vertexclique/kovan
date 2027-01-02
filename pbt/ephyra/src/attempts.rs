//! A transaction that gives up.

use kovan_stm::{Stm, StmError, Transaction};

/// `stm.try_atomically(f)`, except that the attempt after the `most`-th is not made: `None`.
/// `atomically` tries again for good, so a variable that stays locked would end the process at
/// the case limit and nothing would shrink. An error of `f` other than a retry fails the case,
/// as `atomically` does.
#[track_caller]
pub fn within<T>(
    stm: &Stm,
    most: usize,
    mut f: impl FnMut(&mut Transaction) -> Result<T, StmError>,
) -> Option<T> {
    let mut made = 0;
    let mut gave_up = false;
    let outcome = stm.try_atomically(|tx| {
        if made == most {
            gave_up = true;
            return Err(StmError::User("out of attempts".to_owned()));
        }
        made += 1;
        f(tx)
    });
    match outcome {
        Ok(value) => Some(value),
        Err(_) if gave_up => None,
        Err(error) => panic!("Transaction failed with error: {error:?}"),
    }
}
