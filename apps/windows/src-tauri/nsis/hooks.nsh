; Nearby installer extras. Tauri runs these macros at the end of install and uninstall.
; The firewall rule is for this program only (not a port), on every network type, because the
; pairing check is what protects a transfer. The Send To shortcut belongs to the signed-in
; person, so it is made under the "current" shell context and the installer's "all" context is
; put back afterwards. Uninstall never touches received files, settings or saved keys.

!macro NSIS_HOOK_POSTINSTALL
  ; Remove any older rule of the same name first so a reinstall does not stack rules.
  nsExec::ExecToLog 'netsh advfirewall firewall delete rule name="Nearby"'
  Pop $0
  ; Windows adds its own Block rules for this program when someone presses Cancel on the
  ; "allow access" question, and a Block rule beats an Allow rule. Clear every rule for it.
  nsExec::ExecToLog 'netsh advfirewall firewall delete rule name=all program="$INSTDIR\${MAINBINARYNAME}.exe"'
  Pop $0
  nsExec::ExecToLog 'netsh advfirewall firewall add rule name="Nearby" dir=in action=allow program="$INSTDIR\${MAINBINARYNAME}.exe" enable=yes profile=any'
  Pop $0

  SetShellVarContext current
  CreateShortCut "$SENDTO\Nearby.lnk" "$INSTDIR\${MAINBINARYNAME}.exe"
  SetShellVarContext all
!macroend

!macro NSIS_HOOK_POSTUNINSTALL
  nsExec::ExecToLog 'netsh advfirewall firewall delete rule name="Nearby"'
  Pop $0

  SetShellVarContext current
  Delete "$SENDTO\Nearby.lnk"
  SetShellVarContext all
!macroend
