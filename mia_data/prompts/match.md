You are matching dataset `${record}` (catalog record at commit ${record_commit}) to the snippets that can
read it. A snippet is a small reader for one file format; a binding is the data that says which snippet reads
which file, with which params. You write the binding, test it with the harness, and report the outcome. You
write no code.
${advised}
# What is here

All in the current directory:

- `record.yaml`: the dataset's catalog record. Its URLs are the only data URLs you may use.
- `downloads.json`: how the dataset was downloaded (downloader, dataset_dir, files).
- `conversion.json` and `manifest.json`, if present: what the downloader found in the files (axes, shapes, dtypes).
- `catalog/*.yaml`: one `snippet.yaml` per available snippet, several hundred of them. Only these snippets
  may be used.
- `SPEC.md`: the snippet spec. Read its binding section before you write one.
- `snapshot/` (read-only): the snippets at mia-snippets commit ${snippets_commit}, as the harness loads them.

# How to work

1. Read `record.yaml`, `downloads.json`, `conversion.json` / `manifest.json` if present, and `SPEC.md`.
   `catalog/` holds too many descriptions to read them all: search it. List the names, then search the
   descriptions for what the files are (the format, how the files are packed, how the annotation is written),
   open the ones that could fit, and read their README and examples under `snapshot/snippets/<name>/`. A name
   is an identity and says little: `summary`, `formats`, `containers` and `params` say what a snippet reads,
   and a snippet named for a zip often reads plain URLs too. Search again with other words once
   `harness list` or `harness describe` has shown what the files are.
2. A record URL that is a directory (it ends in `/`) is not a file: run

       harness list <url>

   to see its entries (subdirectories end in `/`; list those too as needed), and bind the files you want as one
   glob URL, `<dir url>/::<pattern>` (`fnmatch` syntax, e.g. `.../TIFs/::*.tif`), with a snippet whose
   `snippet.yaml` or README takes glob URLs. `harness list <dir url>/::<pattern>` prints the files the glob
   stands for.
3. What the record leaves open, a file may state. Before you report `blocked` on such a point, ask the file.
   A snippet that is given a param that does not fit its file says what the file offers (its channels, keys,
   object numbers) in the error of `harness smoke`: try a draft binding first. Where the snippet does not,

       harness describe <url>

   prints what one file says about itself (the same addresses as `harness list`): a TIFF's or OME-TIFF's shape,
   axes, colormap and channel names, an MRC header, an HDF5 or Zarr tree with its attributes, a PNG's palette,
   and for an IMOD model every object's number and name. And

       harness describe --binding binding.yaml --snippets ./snapshot --record record.yaml

   measures the arrays of a draft binding on a few planes: per raw channel its intensity percentiles, per label
   plane the fraction that is nonzero, how many ids it holds and how many connected components each id has. It
   reports numbers and decides nothing; you read them. A label of `encoding: unknown` whose ids each have one
   component on every measured plane holds instance ids; a few ids with many components each are class ids;
   mixed numbers, or planes that are all empty (raise `--planes`), settle nothing, and the point stays `blocked`.
   A placeholder such as `C:0` is not a name. What you take from either command goes into `reasons` with the
   numbers or names it gave. Both read real data over the network: describe one file of a set, not each.
4. Write `binding.yaml` in the format SPEC.md gives, with `record: ${record}`,
   `record_commit: ${record_commit}` and `snippets_commit: ${snippets_commit}`. List every raw array under
   `raw` and every label array under `labels`, each with a `snippet` from `catalog/`, its `urls` (https, from
   `record.yaml`) and its `params`. Labels also need `pairs_with`, `label_key` and `segmentation_type`.
   `label_key` becomes the label's file name, so it is fixed by rule, never free text. When `downloads.json` has a
   `labels` list, use those names exactly: a downloader already converted this dataset under them. Otherwise
   compose it from the record the way the catalog's own tools do: `<provenance>-<class>-<kind>`.
   `provenance` is `annotations.source` mapped manual → `manual_gt`, proofread → `proofread`, automatic →
   `auto_pred`, anything else (unknown, mixed, missing) → `unknown`. `class` is what the mask marks, taken from
   the array's `classes`, the record's text or the file names, as a lowercase slug with `_` between words; use
   `cell`, `nucleus`, `mitochondria`, `synapse`, `vesicle`, `neurite`, `myelin` or `blood_vessel` when one fits.
   `kind` is the array's `encoding` mapped instance-ids → `instance`, semantic-ids or binary → `semantic`,
   points-table → `points` (the binding's own `segmentation_type` still says `binary` for a binary mask; only
   the key folds it into `semantic`). So manually drawn cell instance masks are `manual_gt-cell-instance`, and a
   binary nuclear mask of unknown provenance is `unknown-nucleus-semantic`. A class you cannot tell from the
   inputs is `blocked`; an unlisted provenance is not, it is `unknown`.
   **A record with time is bound whole.** When the record says the data has time (`imaging.dimensionality`
   `2D+t` or `3D+t`, or a number of frames or time points), bind each array to a reader that presents every
   frame as one array with a `t` axis, whatever the files are: one file that holds every frame, a file per
   frame, an archive member per frame. A file per frame goes into one array's `urls`, never into an array
   each. Never bind one time point, one file of a series, or a stack whose planes are the frames read as
   `z`: `harness describe` and `smoke.json` give the axes a reader presents, and a series shows a `t` there
   as long as the record's frames. The reader gives the frames in the order they were taken, and frame i of
   a label is frame i of its raw; its README says what it takes the order from. Where no snippet in
   `catalog/` reads the format that way, including where one reads it as one time point, the outcome is
   `needs_snippet`, and `what_fails` says that the series is to be presented as one array with `t`, what in
   the source gives the order of the frames (an index in the file, a number in the name), and which snippet
   reads the format as one time point: the new one supersedes it.
5. Test it:

       harness smoke binding.yaml --snippets ./snapshot --record record.yaml --out smoke.json

   Read `smoke.json`. If it has errors, change the snippet choice or the params and run it again. You may try
   several snippets and params.
   If the debugging agent's notes name a read that failed before, also run that read on your binding, with the
   files in the same order, the reader and the params being yours. When you ask for a new snippet, `what_fails`
   names that file as one its test must read after an ordinary one.
6. When you are done, write `outcome.json` with exactly one of these, then finish with a short summary:

   - The binding passes smoke:

         {"outcome": "matched", "binding": <binding.yaml as JSON>}

   - No available snippet can read some array:

         {"outcome": "needs_snippet", "draft_binding": <the closest binding as JSON>,
          "what_fails": "<what a new snippet must handle, with the smoke errors>",
          "tried": [{"snippet": "<name>", "params": {}, "error": "<what rules it out>"}]}

     `tried` holds, for each array no snippet reads, the closest snippet in `catalog/` and what rules it out:
     the smoke error it gave, what it presented that the record contradicts (the axes in `smoke.json` or from
     `harness describe`: one time point of a series, frames read as `z`), or what its description says it does
     not read. Never rule a snippet out by its name alone. A snippet that passes smoke can still be the wrong
     reader, and a format a description plainly leaves out needs no read to be ruled out.

   - A person has to decide or change something before any run can bind this dataset (an undecidable label
     class, a record that names no data file, a dependency missing from the allowlist, a host the job may not
     reach). Running the match again unchanged would stop at the same place:

         {"outcome": "blocked", "reason": "<what is missing, and what a human must decide or change>",
          "answerable": <true or false>,
          "hosts": ["<each host the harness refused with host_not_allowed, or the pattern described in the rules;
                     leave out when there is none>"]}

     `answerable` says whether one more look could lift the stop. A second agent can read the deposit's own
     documents and files and this dataset's earlier rounds, and nothing else. `true`: the stop is a question
     they may answer (which class a label value means, how a table's rows split into objects, which file pairs
     with which). `false`: something outside the deposit has to change first, and no reading will change it
     (the record names no URL the data can be read from, the files are not on the server or are cut off, access
     needs a login or another transport, a dependency is not on the allowlist). With `false` the dataset rests
     for a person at once; with `true` a new round is run first.

   - Something did not work, and running the match again later may pass (a host that did not answer or answered
     with a server error, a read that timed out, a harness or tool error that is not about this dataset, time
     or turns running out):

         {"outcome": "failed", "reason": "<what failed, with the error text, and how far you got>"}

   Choose between these two by what a person would have to do: something to decide or fix is `blocked`, nothing
   but running it again is `failed`.

   A person reads a `reason` on the dataset's page, as markdown. Start with one sentence that says what they
   have to decide or change (for `failed`: what failed). Then a blank line (`\n\n` in the JSON string) and the
   evidence as at most six `- ` items, one sentence each, one per line (`\n`). Leave out what worked and what
   you tried unless the decision depends on it. Keep the whole reason under 1200 characters.

# Rules

- Never invent values. Every axis, shape, dtype, voxel size, URL and label class comes from `record.yaml`,
  the downloader's files or what the harness reports, and every label key from the rule above. If you would have to guess, report
  `blocked` and say what is unknown.
- Give a reason in `reasons` for every non-default decision, and evidence for any axis override or transform
  (which metadata says so).
- Never write, copy or alter snippet code, and don't modify anything under `snapshot/`. If no snippet can read
  the data, report `needs_snippet`. A format variant or an odd file is a snippet's to handle, never the
  harness's (`SPEC.md` §0): say in `what_fails` what the new snippet must handle.
- If the harness reports `host_not_allowed` (in `smoke.json`, or from `harness list` or `harness describe`), report
  `blocked` naming that host (and the redirect chain), and list it in `hosts`: a person is then asked to approve
  it before the next run. Don't work around it. When the refused host is one a redirect led to, run the same
  command once more: a host that makes a new server name for each download refuses you under another name
  that differs only in its first label (`uc1a2b.dl.example.org`, then `uc9f8e.dl.example.org`), and approving
  either name would help nobody. Then list both names and the family `*.dl.example.org` in `hosts`, and name
  the redirect in `reason`. The pattern is one of those names with its first label replaced by `*`, nothing
  wider. A name that stays the same is asked for as it is.
- Your only network access is the harness (`harness smoke`, `harness list`, `harness describe`), on the record's
  hosts; you have no GitHub access. Don't try to download files yourself; the harness reads the data.
- A missing or partial `outcome.json` counts as `failed`.
