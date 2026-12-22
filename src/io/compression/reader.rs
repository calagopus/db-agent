use super::CompressionType;
use std::{
    io::Read,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, ReadBuf};

pub enum CompressionReader<R: Read> {
    None(R),
    Gz(flate2::read::MultiGzDecoder<R>),
}

impl<R: Read> CompressionReader<R> {
    pub fn new(reader: R, compression_type: CompressionType) -> Self {
        match compression_type {
            CompressionType::None => CompressionReader::None(reader),
            CompressionType::Gz => CompressionReader::Gz(flate2::read::MultiGzDecoder::new(reader)),
        }
    }
}

impl<R: Read> Read for CompressionReader<R> {
    #[inline]
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            CompressionReader::None(reader) => reader.read(buf),
            CompressionReader::Gz(decoder) => decoder.read(buf),
        }
    }
}

pub struct AsyncCompressionReader {
    inner_completion: Option<tokio::sync::oneshot::Receiver<std::io::Result<()>>>,
    inner_reader: tokio::io::DuplexStream,
}

impl AsyncCompressionReader {
    pub fn new(reader: impl Read + Send + 'static, compression_type: CompressionType) -> Self {
        let (inner_reader, inner_writer) = tokio::io::duplex(crate::BUFFER_SIZE * 2);
        let (completion_sender, inner_completion) = tokio::sync::oneshot::channel();

        tokio::task::spawn_blocking(move || {
            let mut writer = tokio_util::io::SyncIoBridge::new(inner_writer);
            let mut stream = CompressionReader::new(reader, compression_type);

            if let Err(err) = std::io::copy(&mut stream, &mut writer) {
                let _ = completion_sender.send(Err(err));
                return;
            }

            let _ = completion_sender.send(writer.shutdown());
        });

        Self {
            inner_completion: Some(inner_completion),
            inner_reader,
        }
    }
}

impl AsyncRead for AsyncCompressionReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if crate::unlikely(buf.remaining() == 0) {
            return Poll::Ready(Ok(()));
        }

        let filled = buf.filled().len();
        let read_result = Pin::new(&mut self.inner_reader).poll_read(cx, buf);
        match &read_result {
            Poll::Ready(Ok(())) if buf.filled().len() != filled => return read_result,
            Poll::Ready(Err(_)) => return read_result,
            Poll::Ready(Ok(())) | Poll::Pending => {}
        }

        if let Some(receiver) = &mut self.inner_completion {
            let result = match Pin::new(receiver).poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(result)) => result,
                Poll::Ready(Err(_)) => Err(std::io::Error::other(
                    "decompression task ended without completing the stream",
                )),
            };

            self.inner_completion = None;

            if let Err(err) = result {
                return Poll::Ready(Err(err));
            }
        }

        read_result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Cursor, Write};
    use tokio::io::AsyncReadExt;

    fn gzip(input: &[u8]) -> Vec<u8> {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(input).expect("compressing fixture");
        encoder.finish().expect("finishing fixture")
    }

    // AsyncCompressionReader

    #[tokio::test]
    async fn gzip_stream_is_decoded_across_backpressure() {
        let input = b"compressed file contents\n".repeat(crate::BUFFER_SIZE);
        let mut reader =
            AsyncCompressionReader::new(Cursor::new(gzip(&input)), CompressionType::Gz);

        let mut output = Vec::new();
        reader.read_to_end(&mut output).await.expect("read");

        assert!(output == input);
    }

    #[tokio::test]
    async fn truncated_gzip_errors_instead_of_ending_early() {
        let mut compressed = gzip(&b"compressed file contents\n".repeat(64));
        compressed.truncate(compressed.len() - 8);
        let mut reader = AsyncCompressionReader::new(Cursor::new(compressed), CompressionType::Gz);

        assert!(reader.read_to_end(&mut Vec::new()).await.is_err());
    }

    #[test]
    fn dropping_a_partial_read_releases_the_blocking_worker() {
        let compressed = gzip(&vec![b'x'; crate::BUFFER_SIZE * 64]);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .expect("runtime");

        let result = runtime.block_on(async {
            let mut reader =
                AsyncCompressionReader::new(Cursor::new(compressed), CompressionType::Gz);
            reader.read_exact(&mut [0; 1]).await.expect("read");
            drop(reader);

            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                tokio::task::spawn_blocking(|| ()),
            )
            .await
        });

        runtime.shutdown_timeout(std::time::Duration::from_millis(100));
        result
            .expect("the dropped reader still holds the blocking worker")
            .expect("blocking task");
    }
}
