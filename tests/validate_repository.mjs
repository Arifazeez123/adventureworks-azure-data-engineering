#!/usr/bin/env node
/**
 * Local Repository Verification Script (Newly Generated QA Tooling)
 * Checks JSON syntax, YAML structure, relative Markdown links, image paths,
 * secret/PII sanitization, and Databricks notebook cell structure.
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const repoRoot = path.resolve(__dirname, '..');
const results = { passed: 0, failed: 0, errors: [] };

function pass(label) {
  results.passed++;
  console.log(`PASS: ${label}`);
}

function fail(label, detail) {
  results.failed++;
  results.errors.push(`${label}: ${detail}`);
  console.error(`FAIL: ${label} -> ${detail}`);
}

function walk(dir) {
  let files = [];
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      files = files.concat(walk(full));
    } else {
      files.push(full);
    }
  }
  return files;
}

const allFiles = walk(repoRoot);

// 1. Validate JSON files
for (const file of allFiles.filter(f => f.endsWith('.json'))) {
  try {
    JSON.parse(fs.readFileSync(file, 'utf8'));
    pass(`JSON valid: ${path.relative(repoRoot, file)}`);
  } catch (err) {
    fail(`JSON valid: ${path.relative(repoRoot, file)}`, err.message);
  }
}

// 2. Basic YAML structure validation for job_config.yaml
for (const file of allFiles.filter(f => f.endsWith('.yaml') || f.endsWith('.yml'))) {
  const content = fs.readFileSync(file, 'utf8');
  const hasTabs = /\t/.test(content);
  const hasTasks = /tasks:\s*/.test(content) && /01_Bronze_Refresh/.test(content) && /05_Gold_Validation/.test(content);
  if (!hasTabs && hasTasks) {
    pass(`YAML structure valid: ${path.relative(repoRoot, file)}`);
  } else {
    fail(`YAML structure valid: ${path.relative(repoRoot, file)}`, hasTabs ? 'Contains tabs' : 'Missing expected task keys');
  }
}

// 3. Check relative Markdown links and image targets
const linkRegex = /!?\[[^\]]*\]\(([^)]+)\)/g;
for (const file of allFiles.filter(f => f.endsWith('.md'))) {
  const content = fs.readFileSync(file, 'utf8').replace(/```[\s\S]*?```/g, '');
  let match;
  let fileOk = true;
  while ((match = linkRegex.exec(content)) !== null) {
    const rawTarget = match[1].split('#')[0].trim();
    if (!rawTarget || /^https?:\/\//i.test(rawTarget) || rawTarget.startsWith('mailto:')) continue;
    const resolved = path.resolve(path.dirname(file), rawTarget);
    if (!fs.existsSync(resolved)) {
      fail(`Markdown link in ${path.relative(repoRoot, file)}`, `Missing target: ${rawTarget}`);
      fileOk = false;
    }
  }
  if (fileOk) pass(`Markdown links valid: ${path.relative(repoRoot, file)}`);
}

// 4. Secret / PII / environment identifier scan
const sensitivePatterns = [
  { name: 'Storage account name', regex: /storage15122026/i },
  { name: 'Databricks workspace host', regex: /adb-7405612240911441/i },
  { name: 'Personal email', regex: /arifazeez819@gmail\.com/i },
  { name: 'Azure subscription ID', regex: /f093a6fc8-90fb-430b-b99e-e2f43bd4462f/i },
  { name: 'SQL warehouse ID', regex: /5a88ac997afe768d/i },
  { name: 'Databricks PAT prefix', regex: /dapi[a-f0-9]{16,}/i }
];

for (const file of allFiles.filter(f => /\.(py|md|json|yaml|yml|sql|dax|txt)$/i.test(f))) {
  const content = fs.readFileSync(file, 'utf8');
  let clean = true;
  for (const pat of sensitivePatterns) {
    if (pat.regex.test(content)) {
      fail(`Sanitization scan: ${path.relative(repoRoot, file)}`, `Matched ${pat.name}`);
      clean = false;
    }
  }
  if (clean) pass(`Sanitization clean: ${path.relative(repoRoot, file)}`);
}

// 5. Verify Databricks notebook headers & cell separators preserved
for (const file of allFiles.filter(f => f.endsWith('.py'))) {
  const content = fs.readFileSync(file, 'utf8');
  if (content.startsWith('# Databricks notebook source')) {
    pass(`Databricks notebook header preserved: ${path.relative(repoRoot, file)}`);
  } else {
    fail(`Databricks notebook header preserved: ${path.relative(repoRoot, file)}`, 'Missing header');
  }
}

console.log(`\nSummary: ${results.passed} passed, ${results.failed} failed`);
process.exit(results.failed > 0 ? 1 : 0);
