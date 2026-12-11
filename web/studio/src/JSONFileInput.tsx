export function JSONFileInput({ label, disabled, onFile }: {
  label: string
  disabled?: boolean
  onFile: (file: File) => void | Promise<void>
}) {
  return <label className="json-file-input">
    <span>{label}</span>
    <input type="file" accept=".json,application/json" disabled={disabled} onChange={(event) => {
      const file = event.currentTarget.files?.[0]
      event.currentTarget.value = ''
      if (file) void onFile(file)
    }} />
  </label>
}
