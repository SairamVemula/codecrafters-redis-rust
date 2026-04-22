use std::time::Instant;

pub type ValueWithExpiry = (Value, Option<Instant>);

pub enum Value {
    Text(String),
    List(Vec<String>),
}

impl Value {
    // pub fn new_list() -> Self {
    //     Value::List(Vec::new())
    // }
    pub fn to_string(&self) -> String {
        match self {
            Self::Text(s) => s.clone(),
            _ => "".to_string(),
        }
    }
    pub fn len(&self) -> usize{
        match self {
            Self::Text(s) => s.len(),
            Self::List(v) => v.len()
        }
    }
    // pub fn rpush(&mut self, v: String) -> Result<usize, String> {
    //     match self {
    //         Value::List(list) => {
    //             list.push(v);
    //             Ok(list.len())
    //         }
    //         _ => Err("WRONGTYPE".into()),
    //     }
    // }
}
