// Export the prod216 fixedwidth tables (companies and persons) to the private bucket, but only when the lakehouse has a newer production date than the last snapshot

import { tmpdir } from "node:os";
import { randomUUIDv7 } from "bun";
import { mkdir } from "fs/promises";
import { type FileConfig, uploadLocalFiles } from "./utils.ts";
import type { DuckDBConnection } from "@duckdb/node-api";

const privateSnapshotBucket = process.env.PRIVATE_SNAPSHOT_BUCKET;

const tables = ["companies", "persons"];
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

export async function snapshotFixedwidth(connection: DuckDBConnection) {
  if (!privateSnapshotBucket) {
    throw new Error("PRIVATE_SNAPSHOT_BUCKET environment variable is required");
  }

  const productionDates: Record<string, string | null> = {};
  for (const table of tables) {
    const res = await connection.runAndReadAll(`
      SELECT max(production_date)::VARCHAR AS productionDate
      FROM lakehouse.fixedwidth.prod216_${table};
    `);
    productionDates[table] = res.getRowObjects()[0]?.productionDate as string | null;
  }
  console.log("Production dates in lakehouse", productionDates);
  const latestProductionDate = Object.values(productionDates)
    .filter((d) => d !== null)
    .toSorted()
    .at(-1);
  if (!latestProductionDate) {
    console.log("No fixedwidth data in lakehouse, skipping snapshot");
    connection.closeSync();
    return;
  }

  const manifestFile = Bun.s3.file(manifestPath, { bucket: privateSnapshotBucket });
  const previousManifest = (await manifestFile.exists()) ? await manifestFile.json() : null;
  console.log("Last snapshot production date", previousManifest?.productionDate);
  // ISO dates compare correctly as strings
  if (previousManifest?.productionDate >= latestProductionDate) {
    console.log("Snapshot is already up to date with production date", latestProductionDate);
    connection.closeSync();
    return;
  }

  // export from duckdb to local filesystem and then use bun's s3 client to upload to s3
  const outputDir = tmpdir() + "/companies-catalogue/" + randomUUIDv7() + "/fixedwidth";
  console.log("Exporting to local directory", outputDir);
  await mkdir(outputDir, { recursive: true });

  const outputFiles: any[] = [];
  const tableMetadata: Record<string, any> = {};

  for (const table of tables) {
    console.time(`create local copy of ${table}`);
    // production date is recorded in the manifest, not in the exported files
    await connection.run(`
      CREATE OR REPLACE TABLE local.fixedwidth.${table} AS
      SELECT * EXCLUDE (production_date) FROM lakehouse.fixedwidth.prod216_${table};
    `);
    console.timeEnd(`create local copy of ${table}`);

    const tableDownloads: any[] = [];
    for (const file of fileTypes) {
      const outFileName = `prod216_${table}${file.extension}`;
      console.time(`export ${table} ${file.extension}`);
      const filesRes = await connection.runAndReadAll(`
        COPY (FROM local.fixedwidth.${table})
        TO '${outputDir}/${outFileName}'
        (FORMAT ${file.format}, COMPRESSION ${file.compression}, RETURN_FILES true);
      `);
      console.timeEnd(`export ${table} ${file.extension}`);

      const outputs = await uploadLocalFiles(
        filesRes,
        file,
        "fixedwidth/",
        { table },
        privateSnapshotBucket,
      );
      tableDownloads.push(...outputs);
      outputFiles.push(...outputs);
    }

    const metadataRes = await connection.runAndReadAll(`
      SELECT COUNT(*)::DOUBLE as recordCount FROM local.fixedwidth.${table};
    `);
    const metadataRow = metadataRes.getRowObjects()[0];
    console.log(`Metadata ${table}`, metadataRow);

    tableMetadata[table] = {
      ...metadataRow,
      productionDate: productionDates[table],
      downloads: tableDownloads,
    };

    await connection.run(`DROP TABLE IF EXISTS local.fixedwidth.${table};`);
    console.log(`Dropped local ${table} to free space`);
  }

  console.log("Exported files", JSON.stringify(outputFiles));

  // written last, so a failed export is retried on the next run
  const manifest = {
    streamPath: "fixedwidth",
    snapshotPublishedAt: new Date().toISOString(),
    productionDate: latestProductionDate,
    tables,
    tableMetadata,
    downloads: outputFiles,
  };
  await manifestFile.write(JSON.stringify(manifest), { type: "application/json" });
  console.log("Manifest uploaded to S3");
  connection.closeSync();
}
