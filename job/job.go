package job

import "errors"

func sillyJob(jobID string) (state string, err error) {
	if len(jobID) < 1 {
		return "", errors.New("job id cannot be empty")
	}
	return "pending", nil
}
