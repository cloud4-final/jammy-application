package main

import (
	"context"
	"encoding/json"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
)

// stateKey holds the per-asset max epoch as a JSON object.
const stateKey = "max_epoch.json"

// epochStore keeps maxEpoch across leader changes.
type epochStore interface {
	Load(ctx context.Context) (map[string]int64, error)
	Save(ctx context.Context, maxEpoch map[string]int64) error
}

// configMapStore keeps maxEpoch in one ConfigMap that plantsim creates itself,
// so a Helm upgrade never resets it.
type configMapStore struct {
	client typedcorev1.ConfigMapInterface
	name   string
}

func (s configMapStore) Load(ctx context.Context) (map[string]int64, error) {
	maxEpoch := map[string]int64{}
	cm, err := s.client.Get(ctx, s.name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return maxEpoch, nil
	}
	if err != nil {
		return nil, err
	}
	if raw := cm.Data[stateKey]; raw != "" {
		if err := json.Unmarshal([]byte(raw), &maxEpoch); err != nil {
			return nil, err
		}
	}
	return maxEpoch, nil
}

func (s configMapStore) Save(ctx context.Context, maxEpoch map[string]int64) error {
	raw, err := json.Marshal(maxEpoch)
	if err != nil {
		return err
	}
	cm, err := s.client.Get(ctx, s.name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = s.client.Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: s.name},
			Data:       map[string]string{stateKey: string(raw)},
		}, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	if cm.Data == nil {
		cm.Data = map[string]string{}
	}
	cm.Data[stateKey] = string(raw)
	_, err = s.client.Update(ctx, cm, metav1.UpdateOptions{})
	return err
}
