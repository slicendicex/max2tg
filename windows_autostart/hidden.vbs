Option Explicit

Dim shell, command, quote
Set shell = CreateObject("WScript.Shell")
quote = Chr(34)
command = quote & shell.ExpandEnvironmentStrings("%SystemRoot%") & _
    "\System32\WindowsPowerShell\v1.0\powershell.exe" & quote & _
    " -noprofile -noninteractive -executionpolicy bypass -file " & _
    quote & WScript.Arguments(0) & quote & " -command run"
WScript.Quit shell.Run(command, 0, True)
