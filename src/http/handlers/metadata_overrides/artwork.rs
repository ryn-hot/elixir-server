use std::io::Cursor;

use image::{ImageFormat, ImageReader, Limits, codecs::jpeg::JpegEncoder};

use crate::http::error::{ApiError, ApiResult};

pub(super) const MAX_UPLOAD_BYTES: usize = 5 * 1024 * 1024;
const MAX_EDGE: u32 = 4096;
const MAX_PIXELS: u64 = 12_000_000;

pub(super) fn normalize(input: &[u8]) -> ApiResult<Vec<u8>> {
    let invalid = || ApiError::bad_request("upload a valid JPEG, PNG, or WebP image");
    let format = image::guess_format(input).map_err(|_| invalid())?;
    if !matches!(
        format,
        ImageFormat::Jpeg | ImageFormat::Png | ImageFormat::WebP
    ) {
        return Err(invalid());
    }
    let (width, height) = ImageReader::with_format(Cursor::new(input), format)
        .into_dimensions()
        .map_err(|_| invalid())?;
    if width > MAX_EDGE || height > MAX_EDGE || u64::from(width) * u64::from(height) > MAX_PIXELS {
        return Err(ApiError::bad_request(
            "artwork dimensions exceed the upload limit",
        ));
    }

    let mut limits = Limits::default();
    limits.max_image_width = Some(MAX_EDGE);
    limits.max_image_height = Some(MAX_EDGE);
    limits.max_alloc = Some(96 * 1024 * 1024);
    let mut reader = ImageReader::with_format(Cursor::new(input), format);
    reader.limits(limits);
    let image = reader.decode().map_err(|_| invalid())?;
    // Re-encode decoded pixels so we never serve the uploaded bytes or their embedded metadata.
    let image = image.thumbnail(1200, 1800).into_rgb8();
    let mut bytes = Vec::new();
    JpegEncoder::new_with_quality(&mut bytes, 85)
        .encode_image(&image)
        .map_err(super::internal)?;
    Ok(bytes)
}
