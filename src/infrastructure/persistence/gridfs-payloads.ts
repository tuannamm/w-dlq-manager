import { mongo } from 'mongoose';
import type { DlqMessageEntity } from './dlq.entity';

export class GridFsPayloads {
  readonly files: mongo.Collection<any>;
  readonly chunks: mongo.Collection<any>;
  constructor(db: mongo.Db, bucket = 'dlq_payloads') {
    this.files = db.collection(`${bucket}.files`);
    this.chunks = db.collection(`${bucket}.chunks`, { promoteBuffers: true });
  }
  async put(filename: string, bytes: Buffer, reference: string): Promise<void> {
    // Every attempt writes under its own fresh id; nothing is ever rewritten in place.
    const id = new mongo.ObjectId(reference);
    const chunkSize = 255 * 1024;
    // Write the GridFS wire format directly: upload streams auto-create indexes, forbidden by IX-D4.
    for (
      let offset = 0, n = 0;
      offset < bytes.length;
      offset += chunkSize, n++
    ) {
      await this.chunks.insertOne(
        { files_id: id, n, data: bytes.subarray(offset, offset + chunkSize) },
        { writeConcern: { w: 'majority', j: true } },
      );
    }
    await this.files.insertOne(
      {
        _id: id,
        filename,
        length: bytes.length,
        chunkSize,
        uploadDate: new Date(),
      },
      { writeConcern: { w: 'majority', j: true } },
    );
  }
  async read(reference: string): Promise<Buffer> {
    const _id = new mongo.ObjectId(reference);
    const file = await this.files.findOne({ _id });
    if (!file) throw new Error('GridFS payload not found');
    const buffers: Buffer[] = [];
    let expected = 0;
    for await (const chunk of this.chunks
      .find({ files_id: _id })
      .sort({ n: 1 })) {
      if (chunk.n !== expected++)
        throw new Error('GridFS payload chunk missing');
      buffers.push(
        Buffer.isBuffer(chunk.data)
          ? chunk.data
          : Buffer.from(chunk.data.buffer),
      );
    }
    const bytes = Buffer.concat(buffers);
    if (bytes.length !== file.length)
      throw new Error('GridFS payload length mismatch');
    return bytes;
  }
  async remove(reference: string): Promise<void> {
    const id = new mongo.ObjectId(reference);
    await this.chunks.deleteMany({ files_id: id });
    await this.files.deleteOne({ _id: id });
  }
  async fenceStale(
    messages: mongo.Collection<DlqMessageEntity>,
    graceMs: number,
  ): Promise<void> {
    const cutoff = new Date(Date.now() - graceMs);
    // Fence stale attempts first: once the exact entry is pulled, its writer can no longer publish.
    for await (const message of messages.find(
      { 'pendingUploads.startedAt': { $lt: cutoff } },
      { projection: { pendingUploads: 1 } },
    ))
      for (const { id, startedAt } of message.pendingUploads ?? []) {
        if (startedAt >= cutoff) continue;
        const fenced = await messages.updateOne(
          {
            _id: message._id,
            pendingUploads: { $elemMatch: { id, startedAt } },
          },
          { $pull: { pendingUploads: { id } } },
          { writeConcern: { w: 'majority', j: true } },
        );
        if (fenced.modifiedCount) await this.remove(id);
      }
  }
  // Rare safety net: deleted records, and attempts that could not remove their own chunks.
  async sweep(
    messages: mongo.Collection<DlqMessageEntity>,
    graceMs: number,
  ): Promise<void> {
    const cutoff = new Date(Date.now() - graceMs);
    // An id is pushed before its first chunk, so one that no document mentions can never be published.
    // Pending is checked before published: publication moves an id in that direction only.
    const referenced = async (id: string) =>
      (await messages.findOne(
        { 'pendingUploads.id': id },
        { projection: { _id: 1 } },
      )) ??
      (await messages.findOne(
        { $or: [{ payloadRef: id }, { metadataRef: id }] },
        { projection: { _id: 1 } },
      ));
    for await (const file of this.files.find(
      { uploadDate: { $lt: cutoff } },
      { projection: { _id: 1 } },
    ))
      if (!(await referenced(file._id.toHexString())))
        await this.remove(file._id.toHexString());
    // Interrupted uploads have chunks but no files document.
    // Grouping on the sorted index prefix is a distinct scan: no chunk document is fetched.
    for await (const { _id } of this.chunks.aggregate([
      { $sort: { files_id: 1, n: 1 } },
      { $group: { _id: '$files_id' } },
    ]))
      if (
        _id.getTimestamp() < cutoff &&
        !(await referenced(_id.toHexString())) &&
        !(await this.files.findOne({ _id }))
      )
        await this.chunks.deleteMany({ files_id: _id });
  }
}
