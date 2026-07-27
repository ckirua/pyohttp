use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{
    PyAny, PyAnyMethods, PyBytes, PyBytesMethods, PyMapping, PyMappingMethods, PyModule,
    PyString, PyTuple,
};

#[derive(Clone)]
enum PartContent {
    Bytes(Vec<u8>),
    Text(String),
}

impl PartContent {
    fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Bytes(value) => value,
            Self::Text(value) => value.as_bytes(),
        }
    }
}

/// An owned, reusable multipart part. No Python references are retained.
#[pyclass(frozen, module = "pyohttp")]
#[derive(Clone)]
pub(crate) struct MultipartPart {
    content: PartContent,
    filename: Option<String>,
    content_type: Option<String>,
    headers: Vec<(String, String)>,
}

impl MultipartPart {
    fn from_python(
        content: &Bound<'_, PyAny>,
        filename: Option<String>,
        content_type: Option<String>,
        headers: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let content = parse_content(content)?;

        if let Some(value) = filename.as_deref() {
            validate_parameter(value, "filename", true)?;
        }
        if let Some(value) = content_type.as_deref() {
            validate_content_type(value)?;
        }

        let headers = parse_headers(headers)?;
        for (name, _) in &headers {
            if name.eq_ignore_ascii_case("content-disposition")
                || name.eq_ignore_ascii_case("content-length")
            {
                return Err(PyValueError::new_err(format!(
                    "multipart part header {name:?} is controlled by the encoder"
                )));
            }
            if content_type.is_some() && name.eq_ignore_ascii_case("content-type") {
                return Err(PyValueError::new_err(
                    "Content-Type cannot be supplied both as content_type and in headers",
                ));
            }
        }

        Ok(Self {
            content,
            filename,
            content_type,
            headers,
        })
    }
}

#[pymethods]
impl MultipartPart {
    #[new]
    #[pyo3(signature = (content, *, filename=None, content_type=None, headers=None))]
    fn new(
        content: &Bound<'_, PyAny>,
        filename: Option<String>,
        content_type: Option<String>,
        headers: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        Self::from_python(content, filename, content_type, headers)
    }

    #[getter]
    fn content(&self, py: Python<'_>) -> Py<PyAny> {
        match &self.content {
            PartContent::Bytes(value) => PyBytes::new(py, value).into_any().unbind(),
            PartContent::Text(value) => PyString::new(py, value).into_any().unbind(),
        }
    }

    #[getter]
    fn filename(&self) -> Option<String> {
        self.filename.clone()
    }

    #[getter]
    fn content_type(&self) -> Option<String> {
        self.content_type.clone()
    }

    #[getter]
    fn header_items(&self, py: Python<'_>) -> PyResult<Py<PyTuple>> {
        string_pairs_tuple(py, &self.headers)
    }
}

/// A fully buffered multipart/form-data value with a stable encoding.
#[pyclass(frozen, module = "pyohttp")]
#[derive(Clone)]
pub(crate) struct Multipart {
    parts: Vec<(String, MultipartPart)>,
    boundary: String,
    content_type: String,
    encoded: Vec<u8>,
}

impl Multipart {
    /// Returns an owned body suitable for moving into an asynchronous request.
    pub(crate) fn encoded_body(&self) -> Vec<u8> {
        self.encoded.clone()
    }

    pub(crate) fn content_type_header(&self) -> &str {
        &self.content_type
    }

}

#[pymethods]
impl Multipart {
    #[new]
    #[pyo3(signature = (parts, *, boundary=None))]
    fn new(parts: &Bound<'_, PyAny>, boundary: Option<String>) -> PyResult<Self> {
        let parts = parse_parts(parts)?;
        let boundary = match boundary {
            Some(value) => {
                validate_boundary(&value)?;
                if boundary_collides(&value, &parts) {
                    return Err(PyValueError::new_err(
                        "boundary occurs at a delimiter position in part content",
                    ));
                }
                value
            }
            None => generate_boundary(&parts)?,
        };
        let content_type = format!("multipart/form-data; boundary={boundary}");
        let encoded = encode(&parts, &boundary);

        Ok(Self {
            parts,
            boundary,
            content_type,
            encoded,
        })
    }

    #[getter]
    fn parts(&self, py: Python<'_>) -> PyResult<Py<PyTuple>> {
        let mut values = Vec::with_capacity(self.parts.len());
        for (name, part) in &self.parts {
            let part = Py::new(py, part.clone())?;
            values.push((name.as_str(), part).into_pyobject(py)?);
        }
        Ok(PyTuple::new(py, values)?.unbind())
    }

    #[getter]
    fn boundary(&self) -> String {
        self.boundary.clone()
    }

    #[getter]
    fn content_type(&self) -> String {
        self.content_type.clone()
    }
}

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<MultipartPart>()?;
    module.add_class::<Multipart>()?;
    Ok(())
}

fn parse_content(value: &Bound<'_, PyAny>) -> PyResult<PartContent> {
    if let Ok(value) = value.downcast::<PyBytes>() {
        return Ok(PartContent::Bytes(value.as_bytes().to_vec()));
    }
    if let Ok(value) = value.extract::<String>() {
        return Ok(PartContent::Text(value));
    }
    Err(PyTypeError::new_err("content must be bytes or str"))
}

fn parse_headers(value: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<(String, String)>> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };

    let items: Bound<'_, PyAny> = if let Ok(mapping) = value.downcast::<PyMapping>() {
        mapping.items()?.into_any()
    } else {
        value.clone()
    };

    let iterator = items
        .try_iter()
        .map_err(|_| PyTypeError::new_err("headers must be a mapping or a sequence of pairs"))?;
    let mut result = Vec::new();
    for (index, item) in iterator.enumerate() {
        let item = item?;
        let (name, value) = item.extract::<(String, String)>().map_err(|_| {
            PyTypeError::new_err(format!(
                "header item {index} must be a pair of strings"
            ))
        })?;
        validate_header_name(&name)?;
        validate_header_value(&value, &format!("header {name:?}"))?;
        result.push((name, value));
    }
    Ok(result)
}

fn parse_parts(value: &Bound<'_, PyAny>) -> PyResult<Vec<(String, MultipartPart)>> {
    let iterator = value
        .try_iter()
        .map_err(|_| PyTypeError::new_err("parts must be a sequence of (name, part) pairs"))?;
    let mut result = Vec::new();

    for (index, item) in iterator.enumerate() {
        let item = item?;
        let pair = item.downcast::<PyTuple>().map_err(|_| {
            PyTypeError::new_err(format!("part item {index} must be a two-item tuple"))
        })?;
        if pair.len() != 2 {
            return Err(PyTypeError::new_err(format!(
                "part item {index} must be a two-item tuple"
            )));
        }
        let name = pair.get_item(0)?.extract::<String>().map_err(|_| {
            PyTypeError::new_err(format!("part name at index {index} must be str"))
        })?;
        validate_parameter(&name, "part name", false)?;

        let value = pair.get_item(1)?;
        let part = if let Ok(part) = value.extract::<PyRef<'_, MultipartPart>>() {
            part.clone()
        } else {
            MultipartPart::from_python(&value, None, None, None).map_err(|error| {
                if error.is_instance_of::<PyTypeError>(value.py()) {
                    PyTypeError::new_err(format!(
                        "part value at index {index} must be MultipartPart, bytes, or str"
                    ))
                } else {
                    error
                }
            })?
        };
        result.push((name, part));
    }
    Ok(result)
}

fn validate_parameter(value: &str, label: &str, allow_empty: bool) -> PyResult<()> {
    if !allow_empty && value.is_empty() {
        return Err(PyValueError::new_err(format!("{label} cannot be empty")));
    }
    if value.chars().any(char::is_control) {
        return Err(PyValueError::new_err(format!(
            "{label} cannot contain control characters"
        )));
    }
    Ok(())
}

fn validate_boundary(value: &str) -> PyResult<()> {
    if value.is_empty() || value.len() > 70 {
        return Err(PyValueError::new_err(
            "boundary must contain between 1 and 70 ASCII characters",
        ));
    }
    if !value.bytes().all(is_boundary_byte) {
        return Err(PyValueError::new_err(
            "boundary contains a character not permitted by RFC 2046",
        ));
    }
    Ok(())
}

fn is_boundary_byte(value: u8) -> bool {
    value.is_ascii_alphanumeric()
        || matches!(
            value,
            b'\'' | b'(' | b')' | b'+' | b'_' | b',' | b'-' | b'.' | b'/' | b':' | b'=' | b'?'
        )
}

fn validate_header_name(name: &str) -> PyResult<()> {
    if name.is_empty() || !name.bytes().all(is_token_byte) {
        return Err(PyValueError::new_err(format!(
            "invalid multipart header name {name:?}"
        )));
    }
    Ok(())
}

fn is_token_byte(value: u8) -> bool {
    value.is_ascii_alphanumeric()
        || matches!(
            value,
            b'!' | b'#' | b'$' | b'%' | b'&' | b'\'' | b'*' | b'+' | b'-' | b'.'
                | b'^' | b'_' | b'`' | b'|' | b'~'
        )
}

fn validate_header_value(value: &str, label: &str) -> PyResult<()> {
    if value
        .chars()
        .any(|character| character == '\u{7f}' || (character.is_control() && character != '\t'))
    {
        return Err(PyValueError::new_err(format!(
            "{label} contains an invalid control character"
        )));
    }
    Ok(())
}

fn validate_content_type(value: &str) -> PyResult<()> {
    validate_header_value(value, "content_type")?;
    let essence = value.split(';').next().unwrap_or_default().trim();
    let Some((kind, subtype)) = essence.split_once('/') else {
        return Err(PyValueError::new_err(
            "content_type must contain a type and subtype",
        ));
    };
    if kind.is_empty()
        || subtype.is_empty()
        || !kind.bytes().all(is_token_byte)
        || !subtype.bytes().all(is_token_byte)
    {
        return Err(PyValueError::new_err("content_type is not a valid media type"));
    }
    Ok(())
}

fn generate_boundary(parts: &[(String, MultipartPart)]) -> PyResult<String> {
    loop {
        let mut random = [0_u8; 24];
        getrandom::fill(&mut random).map_err(|error| {
            PyRuntimeError::new_err(format!("secure boundary generation failed: {error}"))
        })?;
        let mut value = String::with_capacity(56);
        value.push_str("pyohttp-");
        for byte in random {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            value.push(HEX[(byte >> 4) as usize] as char);
            value.push(HEX[(byte & 0x0f) as usize] as char);
        }
        if !boundary_collides(&value, parts) {
            return Ok(value);
        }
    }
}

fn boundary_collides(boundary: &str, parts: &[(String, MultipartPart)]) -> bool {
    let mut marker = Vec::with_capacity(boundary.len() + 2);
    marker.extend_from_slice(b"--");
    marker.extend_from_slice(boundary.as_bytes());

    parts.iter().any(|(_, part)| {
        let content = part.content.as_bytes();
        content.starts_with(&marker)
            || content.windows(marker.len() + 2).any(|window| {
                window.starts_with(b"\r\n") && window[2..].starts_with(&marker)
            })
    })
}

fn quoted_parameter(value: &str, output: &mut Vec<u8>) {
    for byte in value.as_bytes() {
        if matches!(byte, b'\\' | b'"') {
            output.push(b'\\');
        }
        output.push(*byte);
    }
}

fn encode(parts: &[(String, MultipartPart)], boundary: &str) -> Vec<u8> {
    let mut output = Vec::new();
    for (name, part) in parts {
        output.extend_from_slice(b"--");
        output.extend_from_slice(boundary.as_bytes());
        output.extend_from_slice(b"\r\nContent-Disposition: form-data; name=\"");
        quoted_parameter(name, &mut output);
        output.push(b'"');
        if let Some(filename) = part.filename.as_deref() {
            output.extend_from_slice(b"; filename=\"");
            quoted_parameter(filename, &mut output);
            output.push(b'"');
        }
        output.extend_from_slice(b"\r\n");

        if let Some(content_type) = part.content_type.as_deref() {
            output.extend_from_slice(b"Content-Type: ");
            output.extend_from_slice(content_type.as_bytes());
            output.extend_from_slice(b"\r\n");
        }
        for (header_name, header_value) in &part.headers {
            output.extend_from_slice(header_name.as_bytes());
            output.extend_from_slice(b": ");
            output.extend_from_slice(header_value.as_bytes());
            output.extend_from_slice(b"\r\n");
        }

        output.extend_from_slice(b"\r\n");
        output.extend_from_slice(part.content.as_bytes());
        output.extend_from_slice(b"\r\n");
    }
    output.extend_from_slice(b"--");
    output.extend_from_slice(boundary.as_bytes());
    output.extend_from_slice(b"--\r\n");
    output
}

fn string_pairs_tuple(py: Python<'_>, pairs: &[(String, String)]) -> PyResult<Py<PyTuple>> {
    let mut values = Vec::with_capacity(pairs.len());
    for (name, value) in pairs {
        values.push((name.as_str(), value.as_str()).into_pyobject(py)?);
    }
    Ok(PyTuple::new(py, values)?.unbind())
}
