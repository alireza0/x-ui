package controller

import (
	"net/http"
	"text/template"
	"time"

	"github.com/alireza0/x-ui/logger"
	"github.com/alireza0/x-ui/web/service"
	"github.com/alireza0/x-ui/web/session"

	"github.com/gin-gonic/gin"
)

type LoginForm struct {
	Username string `json:"username" form:"username"`
	Password string `json:"password" form:"password"`
}

type IndexController struct {
	BaseController

	settingService service.SettingService
	userService    service.UserService
	tgbot          service.Tgbot
	loginLimiter   *loginLimiter
}

func NewIndexController(g *gin.RouterGroup) *IndexController {
	a := &IndexController{loginLimiter: newLoginLimiter(5, 5*time.Minute)}
	a.initRouter(g)
	return a
}

func (a *IndexController) initRouter(g *gin.RouterGroup) {
	g.GET("/", a.index)
	g.POST("/login", a.login)
	g.GET("/logout", a.logout)
}

func (a *IndexController) index(c *gin.Context) {
	if session.IsLogin(c) {
		c.Redirect(http.StatusTemporaryRedirect, "xui/")
		return
	}
	html(c, "login.html", "pages.login.title", nil)
}

func (a *IndexController) login(c *gin.Context) {
	var form LoginForm
	err := c.ShouldBind(&form)
	if err != nil {
		pureJsonMsg(c, http.StatusOK, false, I18nWeb(c, "pages.login.toasts.invalidFormData"))
		return
	}
	if form.Username == "" {
		pureJsonMsg(c, http.StatusOK, false, I18nWeb(c, "pages.login.toasts.emptyUsername"))
		return
	}
	if form.Password == "" {
		pureJsonMsg(c, http.StatusOK, false, I18nWeb(c, "pages.login.toasts.emptyPassword"))
		return
	}

	// Throttle password guessing per (client IP, username). The IP is the TCP
	// peer, not X-Forwarded-For, which an attacker could rotate to bypass it.
	limitKey := loginLimitKey(remoteAddrIP(c), form.Username)
	if a.loginLimiter != nil && !a.loginLimiter.allowed(limitKey) {
		logger.Warningf("login rate limited for user \"%s\" from %s", template.HTMLEscapeString(form.Username), remoteAddrIP(c))
		pureJsonMsg(c, http.StatusTooManyRequests, false, I18nWeb(c, "pages.login.toasts.wrongUsernameOrPassword"))
		return
	}

	user := a.userService.CheckUser(form.Username, form.Password)
	timeStr := time.Now().Format("2006-01-02 15:04:05")
	safeUser := template.HTMLEscapeString(form.Username)
	if user == nil {
		if a.loginLimiter != nil {
			a.loginLimiter.recordFailure(limitKey)
		}
		// Never log the attempted password: it may be the real one mistyped,
		// and logs are widely copied into backups and bug reports.
		logger.Infof("wrong username or password: \"%s\" from %s", safeUser, remoteAddrIP(c))
		a.tgbot.UserLoginNotify(safeUser, getRemoteIp(c), timeStr, 0)
		pureJsonMsg(c, http.StatusOK, false, I18nWeb(c, "pages.login.toasts.wrongUsernameOrPassword"))
		return
	} else {
		if a.loginLimiter != nil {
			a.loginLimiter.recordSuccess(limitKey)
		}
		logger.Infof("%s Successful Login ,Ip Address: %s\n", safeUser, getRemoteIp(c))
		a.tgbot.UserLoginNotify(safeUser, getRemoteIp(c), timeStr, 1)
	}

	err = session.SetLoginUser(c, user)
	if err == nil {
		logger.Infof("%s logged in successfully", user.Username)
	} else {
		logger.Error("Unable to set login user")
	}
	jsonMsg(c, I18nWeb(c, "pages.login.toasts.successLogin"), err)
}

func (a *IndexController) logout(c *gin.Context) {
	user := session.GetLoginUser(c)
	if user != nil {
		logger.Infof("%s logged out successfully", user.Username)
	}
	session.ClearSession(c)
	c.Redirect(http.StatusTemporaryRedirect, c.GetString("base_path"))
}
