use super::*;

#[test]
fn escape_xml_text_escapes_entities_and_preserves_legal_whitespace() {
    assert_eq!(
        escape_xml_text("a & b < c > \"d\" 'e'\t\n\r"),
        "a &amp; b &lt; c &gt; &quot;d&quot; &#39;e&#39;\t\n\r"
    );
}

#[test]
fn escape_xml_inline_flattens_whitespace_controls_to_spaces() {
    assert_eq!(
        escape_xml_inline("line1\nline2\r\tline3"),
        "line1 line2  line3"
    );
}

#[test]
fn escapers_strip_c0_del_c1_bidi_overrides_and_noncharacters() {
    let bidi_samples = [
        '\u{061C}', '\u{200E}', '\u{200F}', '\u{202A}', '\u{202B}', '\u{202C}', '\u{202D}',
        '\u{202E}', '\u{2066}', '\u{2067}', '\u{2068}', '\u{2069}',
    ];
    let mut payload = String::from("ok");
    payload.push('\u{0000}');
    payload.push('\u{0007}');
    payload.push('\u{001B}');
    payload.push('\u{007F}'); // DEL
    payload.push('\u{0080}'); // C1 start
    payload.push('\u{009B}'); // C1 CSI
    payload.push('\u{009F}'); // C1 end
    payload.extend(bidi_samples);
    payload.push('\u{FFFE}');
    payload.push('\u{FFFF}');
    payload.push_str("<'&\">");

    assert_eq!(escape_xml_text(&payload), "ok&lt;&#39;&amp;&quot;&gt;");
    assert_eq!(escape_xml_inline(&payload), "ok&lt;&#39;&amp;&quot;&gt;");
    for ch in bidi_samples {
        assert!(is_bidi_control(ch), "expected {ch:?} to be bidi control");
    }
    assert!(!is_bidi_control('A'));
}

#[test]
fn xml_writer_escapes_attributes_and_text_by_construction() {
    let mut buf = String::new();
    let mut xml = XmlWriter::new(&mut buf);
    xml.open("  ", "text")
        .attr("font-family", "SF Mono, 'JetBrains Mono', \"Quoted\"")
        .attr("data-slug", "exp\"\u{202E}<bad>\n1")
        .finish_text("job '7' & <tag>\u{007F}\u{009B}\u{202E}", true);
    assert_eq!(
        buf,
        "  <text font-family=\"SF Mono, &#39;JetBrains Mono&#39;, &quot;Quoted&quot;\" \
         data-slug=\"exp&quot;&lt;bad&gt; 1\">job &#39;7&#39; &amp; &lt;tag&gt;</text>\n"
    );
}
