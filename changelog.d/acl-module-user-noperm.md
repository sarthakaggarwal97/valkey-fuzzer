### Fixed

- The acl check no longer blames its own rule for a NOPERM the unrestricted base
  run replied too: a module can run a command as a user of its own (usercall's
  `call_with_user_flag`), whose ACL the check's rule on the default user does not
  touch, so its NOPERM is no acl-overreach (fuzzer#272).
