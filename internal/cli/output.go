package cli

import (
	"encoding/json"
	"fmt"
)

func (app *application) writeResult(value any) error {
	encoder := json.NewEncoder(app.stdout)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return fmt.Errorf("write JSON result: %w", err)
	}
	return nil
}
