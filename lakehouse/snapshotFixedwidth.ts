// Export the prod216 fixedwidth tables (companies and persons) as bulk files to the private bucket, and their metadata to the public bucket.
// Safe to run daily: each table is only exported if its files for the lakehouse production date are not all in the bucket yet.

import { tmpdir } from "node:os";
import { randomUUIDv7 } from "bun";
import { mkdir } from "fs/promises";
import { type FileConfig, uploadLocalFiles } from "./utils.ts";
import type { DuckDBConnection } from "@duckdb/node-api";

const snapshotBucket = process.env.SNAPSHOT_BUCKET;
const privateSnapshotBucket = process.env.PRIVATE_SNAPSHOT_BUCKET;

const tables = ["companies", "persons"];
const prefix = "monthly/";
const manifestPath = "fixedwidth-manifest.json";

const fileTypes: FileConfig[] = [
  {
    format: "parquet",
    compression: "snappy",
    extension: ".parquet",
    description: "Parquet",
    split: false,
    sample: false,
    single: true,
    contentType: "application/vnd.apache.parquet",
  },
  {
    format: "csv",
    compression: "zstd",
    extension: ".csv.zst",
    description: "CSV (zstd)",
    split: false,
    sample: false,
    single: true,
    contentType: "application/zstd",
  },
];

const fileName = (table: string, productionDate: string, file: FileConfig) =>
  `prod216_${table}_${productionDate}${file.extension}`;

/** Sizes of the files in the private bucket for this table and production date, by key */
async function listExisting(table: string, productionDate: string) {
  const res = await Bun.s3.list(
    { prefix: `${prefix}prod216_${table}_${productionDate}` },
    { bucket: privateSnapshotBucket },
  );
  return new Map((res.contents ?? []).map((o) => [o.key, o.size ?? 0]));
}

export async function snapshotFixedwidth(connection: DuckDBConnection) {
  if (!snapshotBucket || !privateSnapshotBucket) {
    throw new Error(
      "SNAPSHOT_BUCKET and PRIVATE_SNAPSHOT_BUCKET environment variables are required",
    );
  }

  // each lakehouse table holds a single production date, as every load replaces the previous one
  const lakehouse: Record<string, { productionDate: string; recordCount: number }> = {};
  for (const table of tables) {
    const res = await connection.runAndReadAll(`
      SELECT max(production_date)::VARCHAR AS productionDate, COUNT(*)::DOUBLE AS recordCount
      FROM lakehouse.fixedwidth.prod216_${table};
    `);
    const row = res.getRowObjects()[0];
    if (row?.productionDate) {
      lakehouse[table] = {
        productionDate: row.productionDate as string,
        recordCount: row.recordCount as number,
      };
    }
  }
  console.log("Lakehouse production dates", lakehouse);

  const outputDir = tmpdir() + "/companies-catalogue/" + randomUUIDv7() + "/fixedwidth";
  await mkdir(outputDir, { recursive: true });

  let exported = false;
  const tableMetadata: Record<string, any> = {};
  for (const [table, { productionDate, recordCount }] of Object.entries(lakehouse)) {
    let existing = await listExisting(table, productionDate);
    const missing = fileTypes.filter(
      (f) => !existing.has(prefix + fileName(table, productionDate, f)),
    );
    if (missing.length === 0) {
      console.log(table, "snapshot already exported for production date", productionDate);
    } else {
      console.log(
        table,
        "exporting",
        missing.map((f) => f.extension),
        "for",
        productionDate,
      );
      console.time(`create local copy of ${table}`);
      // production date is in the file name and manifest, not in the exported data
      await connection.run(`
        CREATE OR REPLACE TABLE local.fixedwidth.${table} AS
        SELECT * EXCLUDE (production_date) FROM lakehouse.fixedwidth.prod216_${table};
      `);
      console.timeEnd(`create local copy of ${table}`);

      for (const file of missing) {
        console.time(`export ${table} ${file.extension}`);
        const filesRes = await connection.runAndReadAll(`
          COPY (FROM local.fixedwidth.${table})
          TO '${outputDir}/${fileName(table, productionDate, file)}'
          (FORMAT ${file.format}, COMPRESSION ${file.compression}, RETURN_FILES true);
        `);
        console.timeEnd(`export ${table} ${file.extension}`);
        await uploadLocalFiles(filesRes, file, prefix, { table }, privateSnapshotBucket);
      }
      await connection.run(`DROP TABLE IF EXISTS local.fixedwidth.${table};`);
      exported = true;
      existing = await listExisting(table, productionDate);
    }

    tableMetadata[table] = {
      recordCount,
      productionDate,
      downloads: fileTypes.map((file) => {
        const key = prefix + fileName(table, productionDate, file);
        const totalSizeBytes = existing.get(key);
        if (totalSizeBytes === undefined) throw new Error(`Expected ${key} in the bucket`);
        return {
          files: [key],
          count: recordCount,
          totalSizeBytes,
          format: file.format,
          extension: file.extension,
          compression: file.compression,
          description: file.description,
          table,
          product: "prod216",
        };
      }),
    };
  }

  // rewrite the manifest only if something changed, or it's missing or behind (e.g. a previous manifest upload failed)
  const manifestFile = Bun.s3.file(manifestPath, { bucket: snapshotBucket });
  const previous = (await manifestFile.exists()) ? await manifestFile.json() : null;
  const upToDate = Object.entries(tableMetadata).every(
    ([table, m]) => previous?.tableMetadata?.[table]?.productionDate === m.productionDate,
  );
  if (exported || !upToDate) {
    const manifest = {
      product: "parsed-fixedwidth",
      snapshotPublishedAt: new Date().toISOString(),
      tables: Object.keys(tableMetadata),
      tableMetadata,
      downloads: Object.values(tableMetadata).flatMap((m) => m.downloads),
    };
    await manifestFile.write(JSON.stringify(manifest), { type: "application/json" });
    console.log("Manifest uploaded to S3");
  } else {
    console.log("Manifest already up to date");
  }
  connection.closeSync();
}
