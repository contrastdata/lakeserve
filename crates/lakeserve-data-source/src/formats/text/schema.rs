//! Reads the schema of files from their texts, for the formats that [`TextFileReader`] reads.

use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::runtime::SpawnedTask;
use datafusion_common::cast::as_string_array;
use datafusion_common::parsers::CompressionTypeVariant;
use datafusion_common::{DataFusionError, Result};
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::file_stream::FileOpener;
use futures::{StreamExt, TryStreamExt, stream};
use lakeserve_function::scalar::text_files::{TextFileReader, TextTypes};
use object_store::ObjectMeta;

use crate::formats::text::rows::TextRowsSource;
use crate::formats::text::source::TextOpener;
use crate::listing::source::ListingFileSample;

/// How many bytes of a file are read by one task.
const PIECE_SIZE: u64 = 16 * 1024 * 1024;

/// The files whose schema is read, each with what opens it.
pub(crate) struct SampledTexts<'a> {
    reader: &'a TextFileReader,
    compression: CompressionTypeVariant,
    objects: Vec<(Arc<TextOpener>, &'a ObjectMeta)>,
}

impl<'a> SampledTexts<'a> {
    pub(crate) fn try_new(
        ctx: &dyn Session,
        reader: &'a TextFileReader,
        files: &'a [ListingFileSample<'_>],
        compression: CompressionTypeVariant,
    ) -> Result<Self> {
        let mut objects = vec![];
        for group in files {
            let batch_size = ctx.config().batch_size();
            let store = Arc::clone(&group.store);
            let texts = TextRowsSource::open_texts(reader, batch_size, compression.into(), store)?;
            let texts = Arc::new(texts);
            objects.extend((group.objects.iter()).map(|object| (Arc::clone(&texts), object)));
        }
        Ok(Self {
            reader,
            compression,
            objects,
        })
    }

    pub(crate) fn objects(&self) -> &[(Arc<TextOpener>, &'a ObjectMeta)] {
        &self.objects
    }

    /// Reads the types of the first `limit` rows, or of all rows, in parallel. `types` starts to
    /// read the types of at most so many rows, from the start of a file or not. What the results
    /// have in common is the schema.
    pub(crate) async fn read_types<T: TextTypes>(
        &self,
        ctx: &dyn Session,
        limit: Option<usize>,
        types: impl Fn(bool, usize) -> T,
    ) -> Result<Vec<T>> {
        let Some(mut limit) = limit else {
            return self.read_all_types(ctx, types).await;
        };
        let mut read = vec![];
        for (texts, object) in &self.objects {
            if limit == 0 {
                break;
            }
            let file = PartitionedFile::from((*object).clone());
            let types = read_piece(Arc::clone(texts), file, types(true, limit)).await?;
            limit = types.limit();
            read.push(types);
        }
        Ok(read)
    }

    async fn read_all_types<T: TextTypes>(
        &self,
        ctx: &dyn Session,
        types: impl Fn(bool, usize) -> T,
    ) -> Result<Vec<T>> {
        let mut pieces = vec![];
        for (texts, object) in &self.objects {
            let in_file = self.pieces(object)?.into_iter();
            pieces.extend(in_file.map(|piece| (Arc::clone(texts), piece)));
        }
        let tasks = pieces.into_iter().map(|(texts, piece)| {
            let from_start = piece.range.as_ref().is_none_or(|range| range.start == 0);
            let types = types(from_start, usize::MAX);
            async move {
                let task = SpawnedTask::spawn(read_piece(texts, piece, types));
                let types = task.join_unwind().await;
                types.map_err(|error| DataFusionError::ExecutionJoin(Box::new(error)))?
            }
        });
        stream::iter(tasks)
            .buffered(ctx.config().target_partitions().max(1))
            .try_collect()
            .await
    }

    /// The parts of a file that are read on their own.
    fn pieces(&self, object: &ObjectMeta) -> Result<Vec<PartitionedFile>> {
        let file = PartitionedFile::from(object.clone());
        if !self.reader.can_split()? || self.compression != CompressionTypeVariant::UNCOMPRESSED {
            return Ok(vec![file]);
        }
        let starts = (0..object.size).step_by(PIECE_SIZE as usize);
        let piece = |start: u64| {
            let end = object.size.min(start + PIECE_SIZE);
            file.clone().with_range(start as i64, end as i64)
        };
        Ok(starts.map(piece).collect())
    }
}

async fn read_piece<T: TextTypes>(
    texts: Arc<TextOpener>,
    file: PartitionedFile,
    mut types: T,
) -> Result<T> {
    let mut batches = texts.open(file)?.await?;
    while types.limit() > 0
        && let Some(batch) = batches.try_next().await?
    {
        types.read(as_string_array(batch.column(0))?)?;
    }
    types.finish()?;
    Ok(types)
}
