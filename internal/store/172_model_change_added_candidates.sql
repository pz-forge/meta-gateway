-- Added rows used to repeat the round's whole additions list in
-- candidates_json. Only removals render or use candidates (remap targets), so
-- the per-added-row copy was dead weight: in production it accounted for >95%
-- of all candidates_json bytes (~8.6MB) and bloated GET /admin/models/changes.
-- New writes store '[]' for added rows; clear the legacy rows so the next GC
-- VACUUM can reclaim the space.
UPDATE model_changes
   SET candidates_json = '[]'
 WHERE kind <> 'removed'
   AND candidates_json <> '[]';
