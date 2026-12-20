package credcheck

import (
	"net/http"

	"github.com/labstack/echo/v5"
)

// RoutePath is the control route that reads and changes the accepted keys.
const RoutePath = "/_gopherstack/credentials"

type keyBody struct {
	AccessKeyID     string `json:"accessKeyId"`
	SecretAccessKey string `json:"secretAccessKey,omitempty"`
}

type listBody struct {
	Keys    []Entry `json:"keys"`
	Enabled bool    `json:"enabled"`
}

// RegisterRoutes mounts GET (list), PUT (replace all, body {"keys":[...]}),
// POST (add one) and DELETE ?accessKeyId= on RoutePath.
func RegisterRoutes(e *echo.Echo, s *Store) {
	respond := func(c *echo.Context) error {
		return c.JSON(http.StatusOK, listBody{Enabled: s.Enabled(), Keys: s.Entries()})
	}

	e.GET(RoutePath, respond)

	e.PUT(RoutePath, func(c *echo.Context) error {
		var body struct {
			Keys []keyBody `json:"keys"`
		}
		if err := c.Bind(&body); err != nil {
			return c.JSON(http.StatusBadRequest, errBody("invalid JSON body"))
		}

		keys := make(map[string]string, len(body.Keys))
		for _, k := range body.Keys {
			if k.AccessKeyID == "" {
				return c.JSON(http.StatusBadRequest, errBody("accessKeyId required"))
			}

			keys[k.AccessKeyID] = k.SecretAccessKey
		}

		s.Replace(keys)

		return respond(c)
	})

	e.POST(RoutePath, func(c *echo.Context) error {
		var body keyBody
		if err := c.Bind(&body); err != nil || body.AccessKeyID == "" {
			return c.JSON(http.StatusBadRequest, errBody("accessKeyId required"))
		}

		s.Put(body.AccessKeyID, body.SecretAccessKey)

		return respond(c)
	})

	e.DELETE(RoutePath, func(c *echo.Context) error {
		if !s.Delete(c.QueryParam("accessKeyId")) {
			return c.JSON(http.StatusNotFound, errBody("no such access key"))
		}

		return respond(c)
	})
}

func errBody(msg string) map[string]string { return map[string]string{"error": msg} }
