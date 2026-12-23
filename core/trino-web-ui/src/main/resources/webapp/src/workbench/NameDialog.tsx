/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
import { useState } from 'react'
import { Button, Dialog, DialogActions, DialogContent, DialogTitle, TextField } from '@mui/material'

interface NameDialogProps {
    title: string
    initial: string
    onSubmit: (name: string) => void
    onClose: () => void
}

export const NameDialog = ({ title, initial, onSubmit, onClose }: NameDialogProps) => {
    const [name, setName] = useState(initial)
    const trimmed = name.trim()
    return (
        <Dialog open onClose={onClose} fullWidth maxWidth="xs">
            <form
                onSubmit={(event) => {
                    event.preventDefault()
                    if (trimmed) {
                        onSubmit(trimmed)
                        onClose()
                    }
                }}
            >
                <DialogTitle>{title}</DialogTitle>
                <DialogContent>
                    <TextField
                        autoFocus
                        fullWidth
                        size="small"
                        label="Name"
                        value={name}
                        onChange={(event) => setName(event.target.value)}
                        sx={{ mt: 1 }}
                    />
                </DialogContent>
                <DialogActions>
                    <Button onClick={onClose}>Cancel</Button>
                    <Button type="submit" variant="contained" disabled={!trimmed}>
                        Save
                    </Button>
                </DialogActions>
            </form>
        </Dialog>
    )
}
