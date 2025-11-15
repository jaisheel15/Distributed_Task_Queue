
/// Simple model representing a queue name and optional metadata.
#[derive(Clone, Debug)]
pub struct Queue {
    pub name: String,
}

impl Queue {
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into() }
    }
}




