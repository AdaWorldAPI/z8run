//! Text Splitter node: splits text into chunks for embedding/RAG pipelines.
//!
//! Supports multiple splitting strategies:
//!   - "fixed": split by character count with overlap
//!   - "sentences": split on sentence boundaries
//!   - "paragraphs": split on double newlines
//!   - "tokens": approximate token count based on character count
//!
//! Outputs:
//!   - "chunks" port: array of text chunks with metadata
//!   - "error" port: on processing errors

use crate::configure_fields;
use crate::engine::NodeExecutor;
use crate::error::Z8Result;
use crate::message::FlowMessage;
use crate::node_factory;
use crate::utils::extract::TEXT_FIELDS;
use crate::utils::node_helpers::error_output;
use tracing::info;

pub struct TextSplitterNode {
    name: String,
    strategy: String,
    chunk_size: usize,
    overlap: usize,
    separator: Option<String>,
}

#[async_trait::async_trait]
impl NodeExecutor for TextSplitterNode {
    async fn process(&self, msg: FlowMessage) -> Z8Result<Vec<FlowMessage>> {
        let text = crate::utils::extract::extract_text(&msg.payload, TEXT_FIELDS);
        if text.is_empty() {
            return Ok(error_output(&msg, "No text found in message"));
        }

        info!(
            node = %self.name,
            strategy = %self.strategy,
            text_len = text.len(),
            "Splitting text"
        );

        let chunks = match self.strategy.as_str() {
            "sentences" => split_by_sentences(&text, self.chunk_size, self.overlap),
            "paragraphs" => split_by_paragraphs(&text, self.chunk_size, self.overlap),
            "tokens" => split_by_tokens(&text, self.chunk_size, self.overlap),
            _ => split_by_fixed(&text, self.chunk_size, self.overlap), // default to fixed
        };

        let total_chunks = chunks.len();
        let chunks_json: Vec<serde_json::Value> = chunks
            .into_iter()
            .enumerate()
            .map(|(idx, (text, start, end))| {
                serde_json::json!({
                    "text": text,
                    "index": idx,
                    "start": start,
                    "end": end,
                })
            })
            .collect();

        let output_payload = serde_json::json!({
            "chunks": chunks_json,
            "total_chunks": total_chunks,
            "strategy": self.strategy,
        });

        info!(node = %self.name, total_chunks = total_chunks, "Text split complete");
        Ok(vec![msg.derive(msg.source_node, "chunks", output_payload)])
    }

    async fn configure(&mut self, config: serde_json::Value) -> Z8Result<()> {
        configure_fields!(config, self,
            "name" => name: str,
            "strategy" => strategy: str,
            "chunkSize" => chunk_size: usize,
            "overlap" => overlap: usize,
        );

        if let Some(v) = config.get("separator").and_then(|v| v.as_str()) {
            self.separator = Some(v.to_string());
        }
        Ok(())
    }

    async fn validate(&self) -> Z8Result<()> {
        if self.chunk_size == 0 {
            return Err(crate::error::Z8Error::Internal(
                "Text splitter requires chunkSize > 0".to_string(),
            ));
        }
        if self.overlap >= self.chunk_size {
            return Err(crate::error::Z8Error::Internal(
                "Text splitter overlap must be less than chunkSize".to_string(),
            ));
        }
        Ok(())
    }

    fn node_type(&self) -> &str {
        "text-splitter"
    }
}

/// Split text by fixed character count with overlap.
/// Returns (text, start_pos, end_pos) tuples; positions are byte offsets.
fn split_by_fixed(text: &str, chunk_size: usize, overlap: usize) -> Vec<(String, usize, usize)> {
    split_by_chars(text, chunk_size, overlap)
}

/// Cut `text` into windows of `size` characters, each starting `overlap`
/// characters before the previous one ended. Windows always end on a
/// character boundary, so no text is lost to a multi-byte character that
/// straddles a cut. Positions are byte offsets into `text`.
fn split_by_chars(text: &str, size: usize, overlap: usize) -> Vec<(String, usize, usize)> {
    // Byte offset of every character start, plus the end of the text.
    let bounds: Vec<usize> = text
        .char_indices()
        .map(|(i, _)| i)
        .chain(std::iter::once(text.len()))
        .collect();
    let chars = bounds.len() - 1;
    let size = size.max(1);
    let step = size.saturating_sub(overlap).max(1);

    let mut chunks = Vec::new();
    let mut first = 0;
    while first < chars {
        let last = std::cmp::min(first + size, chars);
        let (start, end) = (bounds[first], bounds[last]);
        chunks.push((text[start..end].to_string(), start, end));
        if last == chars {
            break;
        }
        first += step;
    }
    chunks
}

/// Split text by sentence boundaries.
fn split_by_sentences(
    text: &str,
    chunk_size: usize,
    overlap: usize,
) -> Vec<(String, usize, usize)> {
    split_by_pieces(text, text.split(['.', '!', '?']), ' ', chunk_size, overlap)
}

/// Split text by paragraph boundaries (double newlines).
fn split_by_paragraphs(
    text: &str,
    chunk_size: usize,
    overlap: usize,
) -> Vec<(String, usize, usize)> {
    split_by_pieces(text, text.split("\n\n"), '\n', chunk_size, overlap)
}

/// Pack trimmed `pieces` of `text` (sentences, paragraphs) into chunks of at
/// most `chunk_size` characters, joined by `joiner`. A piece longer than
/// `chunk_size` becomes a chunk of its own. Each new chunk begins with the
/// last `overlap` characters of the chunk before it.
///
/// `start`/`end` are byte offsets into `text`, taken from where each piece
/// actually sits, so a repeated sentence is located at its own occurrence.
/// When a chunk starts with overlap, `start` is `overlap` characters before
/// the previous chunk's end.
fn split_by_pieces<'a>(
    text: &'a str,
    pieces: impl Iterator<Item = &'a str>,
    joiner: char,
    chunk_size: usize,
    overlap: usize,
) -> Vec<(String, usize, usize)> {
    let mut chunks = Vec::new();
    let mut current = String::new();
    let mut current_chars = 0;
    let mut start = 0;
    let mut end = 0;

    for piece in pieces.map(str::trim).filter(|p| !p.is_empty()) {
        let piece_start = offset_in(text, piece);
        let piece_chars = piece.chars().count();
        if !current.is_empty() && current_chars + 1 + piece_chars > chunk_size {
            chunks.push((current.clone(), start, end));
            // Carry the END of the finished chunk into the next one.
            let skip = current_chars.saturating_sub(overlap);
            current = current.chars().skip(skip).collect();
            current_chars -= skip;
            start = chars_before(text, end, current_chars);
        }
        if current.is_empty() {
            start = piece_start;
        } else {
            current.push(joiner);
            current_chars += 1;
        }
        current.push_str(piece);
        current_chars += piece_chars;
        end = piece_start + piece.len();
    }

    if !current.is_empty() {
        chunks.push((current, start, end));
    }
    chunks
}

/// Byte offset of `part` inside `text`; `part` must be a slice of `text`.
fn offset_in(text: &str, part: &str) -> usize {
    part.as_ptr() as usize - text.as_ptr() as usize
}

/// Byte offset `n` characters before byte offset `end` in `text`.
fn chars_before(text: &str, end: usize, n: usize) -> usize {
    if n == 0 {
        return end;
    }
    text[..end]
        .char_indices()
        .rev()
        .nth(n - 1)
        .map_or(0, |(i, _)| i)
}

/// Split by approximate token count (rough estimate: chars/4 per token).
fn split_by_tokens(text: &str, token_limit: usize, overlap: usize) -> Vec<(String, usize, usize)> {
    // Rough estimate: 4 chars per token.
    split_by_chars(
        text,
        token_limit.saturating_mul(4),
        overlap.saturating_mul(4),
    )
}

node_factory!(TextSplitterNodeFactory, TextSplitterNode, "text-splitter", {
    name: "TextSplitter".to_string(),
    strategy: "fixed".to_string(),
    chunk_size: 512,
    overlap: 50,
    separator: None
});

#[cfg(test)]
mod tests {
    use super::*;

    /// Every chunk, with the overlap removed, rebuilds the input exactly.
    fn rejoin(chunks: &[(String, usize, usize)]) -> String {
        let mut out = String::new();
        let mut covered = 0;
        for (t, start, end) in chunks {
            out.push_str(&t[covered.max(*start) - start..]);
            covered = *end;
        }
        out
    }

    #[test]
    fn fixed_keeps_every_character_of_multibyte_text() {
        // German umlauts and an emoji: 2- and 4-byte characters that the old
        // byte slicing cut through, silently dropping those chunks.
        let text = "Grüße aus Köln 🚀 und Übermorgen schöne Größe ä ö ü ß 🙂 Ende";
        let chunks = split_by_fixed(text, 7, 2);
        assert_eq!(rejoin(&chunks), text);
        for (t, start, end) in &chunks {
            assert_eq!(&text[*start..*end], t);
            assert!(t.chars().count() <= 7);
        }
    }

    #[test]
    fn tokens_keeps_every_character_of_multibyte_text() {
        let text = "日本語のテキストを分割します。".repeat(5);
        let chunks = split_by_tokens(&text, 3, 1);
        assert_eq!(rejoin(&chunks), text);
        assert!(chunks.len() > 2);
    }

    #[test]
    fn sentence_overlap_carries_the_end_of_the_previous_chunk() {
        let chunks = split_by_sentences("Alpha one. Beta two. Gamma three.", 12, 3);
        let texts: Vec<&str> = chunks.iter().map(|c| c.0.as_str()).collect();
        assert_eq!(texts, ["Alpha one", "one Beta two", "two Gamma three"]);
    }

    #[test]
    fn paragraph_overlap_carries_the_end_of_the_previous_chunk() {
        let chunks = split_by_paragraphs("first para\n\nsecond para\n\nthird", 12, 4);
        let texts: Vec<&str> = chunks.iter().map(|c| c.0.as_str()).collect();
        assert_eq!(texts, ["first para", "para\nsecond para", "para\nthird"]);
    }

    #[test]
    fn a_repeated_sentence_is_located_where_it_occurs() {
        let text = "Same here. Something else. Same here.";
        let chunks = split_by_sentences(text, 10, 0);
        let last = chunks.last().unwrap();
        assert_eq!(last.0, "Same here");
        assert_eq!((last.1, last.2), (27, 36));
        for (t, start, end) in &chunks {
            assert_eq!(&text[*start..*end], t);
        }
    }

    #[test]
    fn a_repeated_paragraph_is_located_where_it_occurs() {
        let text = "Grüße\n\nmiddle part\n\nGrüße";
        let chunks = split_by_paragraphs(text, 6, 0);
        for (t, start, end) in &chunks {
            assert_eq!(&text[*start..*end], t);
        }
        assert_eq!(chunks.last().unwrap().1, text.rfind("Grüße").unwrap());
    }

    #[test]
    fn ascii_chunks_are_unchanged() {
        let chunks = split_by_fixed("abcdefghij", 4, 1);
        let texts: Vec<&str> = chunks.iter().map(|c| c.0.as_str()).collect();
        assert_eq!(texts, ["abcd", "defg", "ghij"]);
        assert_eq!((chunks[1].1, chunks[1].2), (3, 7));
    }
}
