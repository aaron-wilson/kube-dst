//! The two bugs this example was written to carry, now fixed by default.

/// Which of the example's deliberate bugs to put back. The fixed operator is
/// `PlantedBugs::none()`; the bugs stay reachable so tests can show that the
/// faults which once exposed them still do.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PlantedBugs {
    /// Create each Job with `generateName`, so a second create after a stale
    /// read or a restart makes a second Job instead of failing.
    pub duplicate_job: bool,
    /// On deletion, drop the finalizer before unregistering from the external
    /// scheduler, so a crash between the two leaks the registration.
    pub leaked_registration: bool,
}

impl PlantedBugs {
    /// The fixed operator.
    pub const fn none() -> Self {
        Self {
            duplicate_job: false,
            leaked_registration: false,
        }
    }

    /// Both bugs.
    pub const fn all() -> Self {
        Self {
            duplicate_job: true,
            leaked_registration: true,
        }
    }
}
