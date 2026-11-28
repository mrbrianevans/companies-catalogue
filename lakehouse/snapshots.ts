// Export snapshots from the datalake for convenient download

import { type FileConfig, streams, uploadLocalFiles } from "./utils.js";
import { setupLakehouseConnection } from "./connection.js";
import { tmpdir } from "node:os";
import { randomUUIDv7 } from "bun";
import { mkdir } from "fs/promises";
import { snapshotXbrl } from "./snapshotXbrl.ts";
import { snapshotCharityData } from "../charity/snapshotCharity.ts";
import { snapshotFixedwidth } from "./snapshotFixedwidth.ts";

const getSchema = (streamPath: string) => streamPath.replaceAll(/[^a-z0-9_]/gi, "_");

const snapshotBucket = process.env.SNAPSHOT_BUCKET;
const privateSnapshotBucket = process.env.PRIVATE_SNAPSHOT_BUCKET;

// filter out dissolved companies, resigned officers, ceased PSCs, etc
const deleteConditions: Record<string, string> = {
  companies: `data.date_of_cessation is null and data.company_status != '"dissolved"'`,
  officers: `data.resigned_on is null`,
  "persons-with-significant-control": `data.ceased_on is null`,
  charges: `data.status != '"fully-satisfied"'`,
  "persons-with-significant-control-statements": `data.ceased_on is null`,
};

async function main(streamPath: string) {
  if (
    !streams.includes(streamPath) &&
    streamPath !== "xbrl" &&
    streamPath !== "charity" &&
    streamPath !== "fixedwidth"
  ) {
    console.log("stream", streamPath, "not in streams list, skipping");
    return;
  }
  const productionDatetime = new Date().toISOString();
  const productionDate = productionDatetime.split("T")[0];
  console.log("Exporting", streamPath, "snapshots on date", productionDate);
  console.time("setup local catalogue");
  const { connection } = await setupLakehouseConnection();
  console.timeEnd("setup local catalogue");

  await connection.run(`USE lakehouse.${getSchema(streamPath)};`);

  const tablesRes = await connection.runAndReadAll(`SHOW TABLES;`);
  const tables = tablesRes.getRowObjects().map((r) => r.name as string);
  console.log("tables in lakehouse", tables);

  await connection.run(`ATTACH 'temp.db' as local;`);
  await connection.run(`SET preserve_insertion_order = false;`);
  await connection.run(`CREATE SCHEMA IF NOT EXISTS local.${getSchema(streamPath)};`);

  if (streamPath === "xbrl") {
    await snapshotXbrl(connection, productionDatetime);
    return;
  }
  if (streamPath === "charity") {
    await snapshotCharityData(connection, productionDatetime);
    return;
  }
  if (streamPath === "fixedwidth") {
    await snapshotFixedwidth(connection);
    return;
  }

  console.time("create local snapshot from lakehouse");
  await connection.run(`
    CREATE OR REPLACE TABLE local.${getSchema(streamPath)}.snapshot AS 
    SELECT * FROM lakehouse.${getSchema(streamPath)}.events
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY resource_uri
        ORDER BY event.timepoint DESC
    ) = 1 and event.type is distinct from 'deleted' and ${deleteConditions[streamPath] ?? "true"};
    `);
  console.timeEnd("create local snapshot from lakehouse");

  const outputFiles = [];
  // export local snapshot to various formats on S3
  const fileTypes: FileConfig[] = [
    {
      format: "json",
      compression: "none",
      extension: ".json",
      description: "JSON",
      split: false,
      sample: true,
      single: false,
    },
    {
      format: "parquet",
      compression: "snappy",
      extension: ".parquet",
      description: "Parquet",
      split: false,
      sample: false,
      single: false,
      contentType: "application/vnd.apache.parquet",
    },
    {
      format: "json",
      compression: "gzip",
      extension: ".json.gz",
      description: "JSON (gzip)",
      split: false,
      sample: false,
      single: false,
      contentType: "application/gzip",
    },
    {
      format: "json",
      compression: "zstd",
      extension: ".json.zst",
      description: "JSON (zstd)",
      split: false,
      sample: true,
      single: true,
      contentType: "application/zstd",
    },
  ];
  // export from duckdb to local filesystem and then use bun's s3 client to upload to s3
  const outputDir = tmpdir() + "/companies-catalogue/" + randomUUIDv7() + "/" + streamPath;
  console.log("Exporting to local directory", outputDir);
  await mkdir(outputDir, { recursive: true });
  //one file
  for (const file of fileTypes.filter((f) => f.single)) {
    const outFileName = `${streamPath}_${productionDate}${file.extension}`;
    console.log("Exporting single file", file.description);
    console.time("export " + file.extension);
    const filesRes = await connection.runAndReadAll(`
        COPY (FROM local.${getSchema(streamPath)}.snapshot) 
        TO '${outputDir}/${outFileName}'
        (FORMAT ${file.format}, COMPRESSION ${file.compression}, RETURN_FILES true);
        `);
    console.timeEnd("export " + file.extension);

    const outputs = await uploadLocalFiles(
      filesRes,
      file,
      "daily/",
      { single: true },
      privateSnapshotBucket,
    );
    outputFiles.push(...outputs);
  }

  // split files
  const fileSizeBytes = 128 * 1024 * 1024;
  const splitOutDir = `${outputDir}/split`;
  await mkdir(splitOutDir, { recursive: true });
  for (const f of fileTypes.filter((fileType) => fileType.split)) {
    const outFilePrefix = `${streamPath}_${productionDate}`;
    console.log(
      "Exporting split files",
      f.description,
      fileSizeBytes / 1024 / 1024,
      "MB max file size",
    );
    console.time("export split " + f.extension);
    const filesRes = await connection.runAndReadAll(`
            COPY (FROM local.${getSchema(streamPath)}.snapshot)
            TO '${splitOutDir}/${outFilePrefix}'
            (FORMAT ${f.format}, OVERWRITE_OR_IGNORE true, COMPRESSION ${f.compression}, FILE_SIZE_BYTES ${fileSizeBytes}, FILENAME_PATTERN '${streamPath}_part_{i}', RETURN_FILES true);
            `);
    console.timeEnd("export split " + f.extension);

    const outputs = await uploadLocalFiles(
      filesRes,
      f,
      "daily/split/",
      { split: true },
      privateSnapshotBucket,
    );
    outputFiles.push(...outputs);
  }

  //sample of 1000 items in public bucket
  const sampleOutDir = `${outputDir}/sample`;
  await mkdir(sampleOutDir, { recursive: true });
  for (const f of fileTypes.filter((fileType) => fileType.sample)) {
    console.time("export sample " + f.extension);
    const filesRes = await connection.runAndReadAll(`
            COPY (FROM local.${getSchema(streamPath)}.snapshot USING SAMPLE 1000) 
            TO '${sampleOutDir}/${streamPath}${f.extension}'
            (FORMAT ${f.format}, COMPRESSION ${f.compression}, RETURN_FILES true);
            `);
    console.timeEnd("export sample " + f.extension);

    const outputs = await uploadLocalFiles(
      filesRes,
      f,
      "sample/",
      { sample: true },
      snapshotBucket,
    );
    outputFiles.push(...outputs);
  }

  console.log("Exported files", JSON.stringify(outputFiles));

  const metadataRes = await connection.runAndReadAll(`
    SELECT 
        COUNT(*)::FLOAT as recordCount,
        MIN(event.timepoint)::FLOAT as minTimepoint,
        MAX(event.timepoint)::FLOAT as maxTimepoint,
        MIN(event.published_at) as minPublishedAt,
        MAX(event.published_at) as maxPublishedAt
    FROM local.${getSchema(streamPath)}.snapshot;
`);
  const metadataRow = metadataRes.getRowObjects()[0];
  console.log("Metadata", metadataRow);

  const manifest = {
    streamPath,
    snapshotPublishedAt: productionDatetime,
    ...metadataRow,
    downloads: outputFiles,
  };
  await Bun.s3.write(`${streamPath}-manifest.json`, JSON.stringify(manifest), {
    bucket: snapshotBucket,
    type: "application/json",
  });
  console.log("Manifest uploaded to S3");
  /*
    Other formats to consider in future:
     - CSV via MongoDB (for nested headers)
     - Avro, ORC, Feather, Lance
     - Zip archive compression
     */
  connection.closeSync();
}

await main(process.argv[2]);
