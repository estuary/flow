begin;

-- Existing sandboxes are hosted by Sprites, which no longer host sandboxes.
-- Their sprites are deleted out of band.
delete from internal.sandboxes;

alter table internal.sandboxes
  drop column handle,
  drop column baseline_checkpoint_id;

commit;
