// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Local `.vortex` reader returning Arrow [`RecordBatch`]es directly.

use std::path::Path;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_schema::{Field, Schema};
use futures_util::TryStreamExt;
use vortex::array::VortexSessionExecute;
use vortex::arrow::ExecuteArrowExt;
use vortex::buffer::ByteBuffer;
use vortex::file::{OpenOptionsSessionExt, VortexFile};
use vortex::session::VortexSession;

use crate::Result;

/// Opens a `.vortex` file from an in-memory [`ByteBuffer`].
pub fn open_vortex_buffer(session: &VortexSession, bytes: ByteBuffer) -> Result<VortexFile> {
    Ok(session.open_options().open_buffer(bytes)?)
}

/// Opens a local `.vortex` file lazily from disk so footer metadata, column projections, and
/// predicate pushdowns avoid reading untouched byte ranges.
pub async fn open_vortex_file(
    session: &VortexSession,
    path: impl AsRef<Path>,
) -> Result<VortexFile> {
    Ok(session.open_options().open_path(path.as_ref()).await?)
}

/// Scans all rows of a `.vortex` file into Arrow [`RecordBatch`]es matching `schema`.
pub async fn read_all_batches(
    session: &VortexSession,
    file: &VortexFile,
    schema: &Schema,
) -> Result<Vec<RecordBatch>> {
    let mut stream = file.scan()?.into_array_stream()?;
    let target_field = Field::new_struct("", schema.fields().clone(), false);
    let mut ctx = session.create_execution_ctx();
    let mut out = Vec::new();
    while let Some(arr) = stream.try_next().await? {
        if arr.is_empty() {
            continue;
        }
        let arrow = arr.execute_arrow(Some(&target_field), &mut ctx)?;
        out.push(RecordBatch::from(arrow.as_struct().clone()));
    }
    Ok(out)
}
