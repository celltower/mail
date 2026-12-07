-- Which account a contact last synced with. Set when that account's address
-- book is removed, so a later sync can attach the contact again only there.
-- Another account's server must not claim it by repeating the UID.
-- A plain integer, not a foreign key: the address book can disappear because
-- its account is being deleted, and a reference to that account would fail
-- the delete. The trigger below clears the number once the account is gone.
ALTER TABLE contact_entries ADD COLUMN origin_account_id INTEGER;

DROP TRIGGER contact_entries_detached;
CREATE TRIGGER contact_entries_detached BEFORE DELETE ON carddav_addressbooks
BEGIN
  DELETE FROM contact_entries WHERE id IN (
    SELECT entry_id FROM carddav_objects WHERE addressbook_id = OLD.id AND deleted = 1
  );
  UPDATE contact_entries SET origin_account_id = OLD.account_id WHERE id IN (
    SELECT entry_id FROM carddav_objects WHERE addressbook_id = OLD.id AND deleted = 0
  );
  UPDATE contact_entries SET detached_unsynced = 1 WHERE id IN (
    SELECT entry_id FROM carddav_objects
    WHERE addressbook_id = OLD.id
      AND (dirty = 1 OR conflict_vcard IS NOT NULL OR conflict_deleted = 1)
  );
END;

CREATE TRIGGER contact_entries_forget_account AFTER DELETE ON accounts
BEGIN
  UPDATE contact_entries SET origin_account_id = NULL WHERE origin_account_id = OLD.id;
END;
