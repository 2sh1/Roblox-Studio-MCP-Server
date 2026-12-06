#[derive(Clone, Copy)]
pub struct Flags {
    pub capture: bool,
    pub fanout: bool,
    pub reannounce: bool,
}

impl Default for Flags {
    fn default() -> Self {
        Self {
            capture: false,
            fanout: true,
            reannounce: true,
        }
    }
}
