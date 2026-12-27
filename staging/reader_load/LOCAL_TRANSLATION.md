# Local translation staging

Use compose.local.yaml together with compose.mt.yaml for isolated tests. The first file alone keeps the existing provider behavior. The overlay selects TRANSLATION_MODE=local on both web and scheduler and supplies the private IndicTrans2 URL. Do not pass production secrets or expose model ports. The overlay disables remote translation, including for quiz questions. News analysis, quiz generation and chat have separate providers and must use fixtures during no-credit checks.

## Requirements

* Use Docker Compose and the existing private staging environment file with disposable UNIARC_DB_PASSWORD and UNIARC_ADMIN_SECRET. Set INDIC_MODEL_PATH to the absolute directory containing the verified CTranslate2 English-to-Indic model, model.bin, associated vocabularies and vocab/model.SRC and vocab/model.TGT. Do not commit the model or credentials.
* Tested IndicTrans2 conversion is adalat-ai/ct2-rotary-indictrans2-en-indic-dist-200M, subdirectory en-indic-200m-ct2/ctranslate2_model. The input should be English. One worker serves the web processes and scheduler. The configured limits are 0.55 CPU and 1350 MiB. PRETRANSLATE_LANGUAGES defaults to te,hi. Previously requested dashboards may also be warmed.
* The international profile is experimental. Leave LOCAL_MADLAD_URL unset on the current VPS. For isolated evaluation on a machine with extra memory set MADLAD_MODEL_PATH to the verified Zoowr/madlad400-3b-mt-ct2-int8 directory containing spiece.model and set LOCAL_MADLAD_URL to http://madlad:8090 with the international profile enabled. This worker has a 5 GiB limit. Candidate checks compare numbers and, for selected languages, weekday, name, negation and rainfall terms. Fact-sensitive text can also require reverse translation. Unverified fields are withheld. These checks cannot guarantee preservation of meaning. Do not publish international translations without human evaluation and sustained capacity tests.
* Translation workers receive plaintext news within the compose network. Keep them private. Do not send private content to a remote URL.

## Verify

Run check_translation_layers.py and check_cache_memory.py in the backend runtime without network access. Run check_mt_quality.py in the model image. The provider checks use fixtures and do not demonstrate live credentials. For the two-edition integration check use staging/reader_load/check_local_mt.py with the disposable compose driver, PostgreSQL named postgres, Redis named redis and the IndicTrans2 worker named indic. This creates a temporary database in the disposable cluster and uses Redis database 15. Remove the test volumes only when finished with that test project.

Confirm the first translated Home edition is ready. During the next update the previous translated edition should be visible with pending status. Confirm the current article appears after translation, repeat reads use cache and quiz answers retain order. Simulate a missing worker to check the app does not call paid translation services. Check real article accuracy with native readers before enabling new languages.

Production still requires separate service provisioning, an updated backup, testing rollback, capacity checks on the target hardware and explicit release approval.


## Release checks

Run check_scheduler_clock.py in the web runtime to simulate steady time, both directions of clock corrections and recovery after a long pause. The standalone scheduler compares wall and monotonic clocks every two seconds. It asks APScheduler to process overdue jobs after a clock step. Existing coalescing and overlap locks stay in place. The guard cannot run while the host is suspended, repair host time synchronization or make a VPS outage invisible.

For an international smoke test, run staging/reader_load/check_international.py on the internal Compose network with the optional madlad service ready. It exercises 59 short examples across 27 targets and fails if any cannot be verified. Check translated names, times, quantities, negation and impact with native speakers before publishing. A successful smoke test does not certify fluency, sustained article throughput or peak production memory.
