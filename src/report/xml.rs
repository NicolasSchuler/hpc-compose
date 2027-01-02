//! Shared XML/SVG/HTML escaping and minimal concrete element writer for
//! offline report renderers.
//!
//! All report renderers share one escaping policy:
//! - escapes `&`, `<`, `>`, `"`, and `'` (`&#39;`)
//! - strips XML 1.0 illegal C0 controls, DEL (`U+007F`), C1 controls
//!   (`U+0080..=U+009F`), Unicode `Bidi_Control` overrides/isolates, and
//!   `U+FFFE`/`U+FFFF` non-characters
//! - preserves `\t`, `\n`, `\r` in multi-line text (`escape_xml_text`) and
//!   flattens them to single spaces in inline labels and attributes
//!   (`escape_xml_inline`).

/// Returns `true` for Unicode `Bidi_Control` characters that can visually
/// reorder untrusted labels in SVG/HTML text and attributes.
#[must_use]
pub(crate) fn is_bidi_control(ch: char) -> bool {
    matches!(
        ch,
        '\u{061C}' | '\u{200E}' | '\u{200F}' | '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}'
    )
}

fn write_escaped(out: &mut String, input: &str, flatten_ws: bool) {
    out.reserve(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            '\t' | '\n' | '\r' => {
                if flatten_ws {
                    out.push(' ');
                } else {
                    out.push(ch);
                }
            }
            c if c.is_control() || is_bidi_control(c) || matches!(c, '\u{FFFE}' | '\u{FFFF}') => {}
            _ => out.push(ch),
        }
    }
}

/// Escapes XML/HTML text while preserving `\t`, `\n`, and `\r` and stripping
/// XML-illegal controls, DEL/C1 controls, bidi overrides, and non-characters.
#[must_use]
pub(crate) fn escape_xml_text(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    write_escaped(&mut out, input, false);
    out
}

/// Escapes single-line XML/HTML text or attribute values, flattening `\t`,
/// `\n`, and `\r` to spaces and stripping unsafe controls and bidi overrides.
#[must_use]
pub(crate) fn escape_xml_inline(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    write_escaped(&mut out, input, true);
    out
}

/// Minimal concrete writer that appends XML/SVG/HTML elements to an existing
/// buffer while escaping every attribute value and text node by construction.
pub(crate) struct XmlWriter<'a> {
    out: &'a mut String,
}

impl<'a> XmlWriter<'a> {
    /// Wraps an existing output buffer.
    pub(crate) fn new(out: &'a mut String) -> Self {
        Self { out }
    }

    /// Starts an element opening tag `<{tag}` preceded by `indent`.
    pub(crate) fn open<'t>(&mut self, indent: &str, tag: &'t str) -> XmlElement<'_, 't> {
        self.out.push_str(indent);
        self.out.push('<');
        self.out.push_str(tag);
        XmlElement { out: self.out, tag }
    }

    /// Writes a complete `<tag attrs...>escaped_text</tag>\n` element.
    pub(crate) fn text_element(
        &mut self,
        indent: &str,
        tag: &str,
        attrs: &[(&str, &str)],
        text: &str,
        inline: bool,
    ) {
        let mut el = self.open(indent, tag);
        for &(name, value) in attrs {
            el.attr(name, value);
        }
        el.finish_text(text, inline);
    }
}

/// In-progress opening tag returned by [`XmlWriter::open`].
pub(crate) struct XmlElement<'w, 't> {
    out: &'w mut String,
    tag: &'t str,
}

impl XmlElement<'_, '_> {
    /// Appends an XML attribute with its value escaped inline.
    pub(crate) fn attr(&mut self, name: &str, value: &str) -> &mut Self {
        self.out.push(' ');
        self.out.push_str(name);
        self.out.push_str("=\"");
        write_escaped(self.out, value, true);
        self.out.push('"');
        self
    }

    /// Closes the opening tag (`>\n`).
    pub(crate) fn finish_open(&mut self) {
        self.out.push_str(">\n");
    }

    /// Closes the tag with escaped text content and its matching closing tag.
    pub(crate) fn finish_text(&mut self, text: &str, inline: bool) {
        self.out.push('>');
        write_escaped(self.out, text, inline);
        self.out.push_str("</");
        self.out.push_str(self.tag);
        self.out.push_str(">\n");
    }
}

#[cfg(test)]
#[path = "xml_tests.rs"]
mod tests;
