# MCS Education Resources
MCS Education Resources is a collection of resources and data users can play around with, read up on and/or explore what data we use in our simulations. 

## What is MCS Education?
MCS Education is a project aimed at providing single-file websites that students, teachers or even entire schools can use, completely free of charge, forever! As a small 2-person team we see that education systems around the world do cost a lot of money while funding for the education sector is being cut time and time again, leaving schools with very little money to innovate or even renew supplies for students. We are aware that our efforts may not single handedly save the education system, but putting forward a cost saving effort may ease the pressure, and that's all we want to do.

In school, we've always wondered why we're being taught certain topics, which did seem redundant back then. Our schools attempted to show us practical implementations of what we were being taught and often fail to do so, due to a lack of tools, and online tools being far too expensive. 

## Simulations and visualisations
We're creating simulations and visualisations that accurately display the impact / reason why a certain topic is so important, and allowing students to also play with these simulations if they want to experiment. All simulations are created with doing our research as much as possible and using as many resources that are publicly available, like the NASA Exoplanet Archive, to make sure our simulations are scientifically accurate. 

## Please, understand the following
Despite our best efforts, though, we're only IT guys. Not every visualisation / simulation will be 100% accurate. No sweat, though, let us know when we get it wrong and we'll fix the issues that come to light. We'll do our best to update inaccuracies as much as possible, though when providing feedback we are requiring you to add valid and trustworthy sources. 

Thank you for taking the time to read. If there's no link to our education platform in this file yet, then our current education platform is not live to the public yet. Stay tuned.


## Automated model ingestion and new solar-system events

Existing manually supplied models and ephemeris generation workflows remain authoritative. New reviewed NASA GLB sources are listed in `NASA_Data/manifests/model_sources.json`; each record contains an exact official HTTPS download URL, source page, credit, rights note, destination filename and size budget. To add a model, append a record and commit it. The model-sync workflow runs on relevant changes, weekly and on manual dispatch. The script validates the host, redirects, file length, GLB container, self-contained asset references and SHA-256 digest, stores imports in `NASA_Data/models/automated/`, and updates `NASA_Data/manifests/automated_models.json`. Existing valid cached imports are reused. It does not replace manually curated assets, automatically accept ambiguous model matches, convert arbitrary formats or bypass attribution review. NASA usage guidelines: https://www.nasa.gov/nasa-brand-center/images-and-media/.

To build an event, use the existing ephemeris-generation process to produce a probe dataset and overlapping major-body data in the established MCS schemas. Create a pending JSON specification using `NASA_Data/events_in_our_solar_system/pending/europa_clipper.json` as a template. Then run:

```sh
node scripts/sync-models.mjs
node scripts/publish-event.mjs NASA_Data/events_in_our_solar_system/pending/europa_clipper.json
# After successful validation and review:
node scripts/publish-event.mjs NASA_Data/events_in_our_solar_system/pending/europa_clipper.json --write
```

The dry run verifies the model checksum, actual local dataset files, schemas, finite state vectors, chronological coverage, explicit reference centre and stage dates. The write command creates the event manifest and adds/enables its catalogue entry; it refuses to overwrite an existing enabled event. Commit the generated event and catalogue together. A GLB alone is not enough to enable a mission. Europa Clipper is intentionally still disabled until its corresponding real trajectory dataset is generated and validated.
