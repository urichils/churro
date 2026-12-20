package main

import (
	"crypto/rand"
	"fmt"
	"math/big"
)

var adjectives = []string{
	"amber", "cinnamon", "crimson", "golden", " toasted", "velvet", "warm", "spicy",
}

var nouns = []string{
	"churro", "sugar", "breeze", "spark", "ember", "drift", "sprinkle", "glaze",
}

func generateCode() string {
	num, err := rand.Int(rand.Reader, big.NewInt(90))
	n := 7
	if err == nil {
		n = int(num.Int64()) + 10
	}
	adj := pickWord(adjectives, "cinnamon")
	noun := pickWord(nouns, "churro")
	return fmt.Sprintf("%d-%s-%s", n, adj, noun)
}

func pickWord(list []string, fallback string) string {
	if len(list) == 0 {
		return fallback
	}
	idx, err := rand.Int(rand.Reader, big.NewInt(int64(len(list))))
	if err != nil {
		return fallback
	}
	return list[idx.Int64()]
}