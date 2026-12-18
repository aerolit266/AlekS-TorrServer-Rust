//! Bound simultaneous metadata resolution. Permits are released on cancellation.
use std::sync::LazyLock;
use tokio::sync::Semaphore;

static RESOLVERS: LazyLock<Semaphore> = LazyLock::new(|| Semaphore::new(8));

pub fn resolvers() -> &'static Semaphore {
    &RESOLVERS
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn permit_is_returned_on_drop() {
        let semaphore = Semaphore::new(1);
        let permit = semaphore.try_acquire().unwrap();
        assert!(semaphore.try_acquire().is_err());
        drop(permit);
        assert!(semaphore.try_acquire().is_ok());
    }
}
