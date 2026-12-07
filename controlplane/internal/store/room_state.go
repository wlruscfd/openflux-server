package store

import (
	"context"
	"fmt"
	"time"
)

func (s *Store) SetKeyRoomState(ctx context.Context, keyID, state, failure, list string, reportedAt time.Time) (bool, error) {
	if list != "" {
		tag, err := s.pool.Exec(ctx, `
			UPDATE keys SET doc_url = $2, room_state = 'ready', room_state_at = now(),
			       room_state_error = NULL, room_list_at = $3, updated_at = now()
			WHERE id = $1 AND deleted_at IS NULL
			  AND (doc_url = '' OR doc_url = $2 OR room_list_at IS NULL OR room_list_at <= $3)
		`, keyID, list, reportedAt)
		if err != nil {
			return false, fmt.Errorf("set key doc url from node: %w", err)
		}
		return tag.RowsAffected() > 0, nil
	}
	_, err := s.pool.Exec(ctx, `
		UPDATE keys SET room_state = $2, room_state_at = now(), room_state_error = NULLIF($3, ''),
		       updated_at = now()
		WHERE id = $1 AND deleted_at IS NULL
	`, keyID, state, failure)
	if err != nil {
		return false, fmt.Errorf("set key room state: %w", err)
	}
	return true, nil
}
