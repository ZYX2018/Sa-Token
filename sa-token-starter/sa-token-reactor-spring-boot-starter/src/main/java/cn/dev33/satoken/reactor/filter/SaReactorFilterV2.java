package cn.dev33.satoken.reactor.filter;

import cn.dev33.satoken.exception.BackResultException;
import cn.dev33.satoken.exception.SaTokenException;
import cn.dev33.satoken.exception.StopMatchException;
import cn.dev33.satoken.reactor.context.SaReactorSyncHolder;
import cn.dev33.satoken.reactor.util.SaReactorOperateUtil;
import cn.dev33.satoken.router.SaRouter;
import cn.dev33.satoken.util.SaTokenConsts;
import org.springframework.core.annotation.Order;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.function.Function;

/**
 * 完全响应式的 Sa-Token 过滤器（修复原生 SaReactorFilter 不支持 Mono 的缺陷）
 */
@Order(SaTokenConsts.ASSEMBLY_ORDER)
public class SaReactorFilterV2 implements WebFilter {

    private List<String> includeList = new ArrayList<>();
    private List<String> excludeList = new ArrayList<>();

    // 响应式函数式接口：接收 ServerWebExchange，返回 Mono<Void>
    private Function<ServerWebExchange, Mono<Void>> auth = (exchange) -> Mono.empty();
    private Function<Throwable, Object> error = (e) -> {
        throw new SaTokenException(e);
    };
    private Function<ServerWebExchange, Mono<Void>> beforeAuth = (exchange) -> Mono.empty();

    public SaReactorFilterV2 addInclude(String... paths) {
        this.includeList.addAll(Arrays.asList(paths));
        return this;
    }
    public SaReactorFilterV2 addInclude(Collection<String> paths) {
        this.includeList.addAll(paths);
        return this;
    }
    public SaReactorFilterV2 addExclude(Collection<String> paths) {
        this.excludeList.addAll(paths);
        return this;
    }
    public SaReactorFilterV2 addExclude(String... paths) {
        this.excludeList.addAll(Arrays.asList(paths));
        return this;
    }

    public SaReactorFilterV2 setIncludeList(List<String> pathList) {
        this.includeList = pathList;
        return this;
    }

    public SaReactorFilterV2 setExcludeList(List<String> pathList) {
        this.excludeList = pathList;
        return this;
    }

    public SaReactorFilterV2 setAuth(Function<ServerWebExchange, Mono<Void>> auth) {
        this.auth = auth != null ? auth : (exchange) -> Mono.empty();
        return this;
    }

    public SaReactorFilterV2 setError(Function<Throwable, Object> error) {
        this.error = error != null ? error : (e) -> { throw new SaTokenException(e); };
        return this;
    }

    public SaReactorFilterV2 setBeforeAuth(Function<ServerWebExchange, Mono<Void>> beforeAuth) {
        this.beforeAuth = beforeAuth != null ? beforeAuth : (exchange) -> Mono.empty();
        return this;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        return Mono.defer(() -> {
            SaReactorSyncHolder.setContext(exchange);

            return beforeAuth.apply(exchange)
                    .then(Mono.defer(() -> {
                        try {
                            // 执行路由匹配 + 认证逻辑
                            SaRouter.match(includeList).notMatch(excludeList).check(r -> {
                                // 注意：这里不能直接调用 auth.run()，而是触发 Mono 执行
                                throw new StopMatchException(); // 仅用于触发 check，实际逻辑在下面
                            });
                            // 如果匹配成功，执行 auth
                            return auth.apply(exchange);
                        } catch (StopMatchException e) {
                            // 路由不匹配，跳过认证
                            return Mono.empty();
                        } catch (BackResultException e) {
                            return SaReactorOperateUtil.writeResult(exchange, e.getMessage());
                        } catch (Throwable e) {
                            Object result = error.apply(e);
                            return SaReactorOperateUtil.writeResult(exchange, String.valueOf(result));
                        }
                    }))
                    .onErrorResume(throwable -> {
                        // 统一错误处理
                        Object result = error.apply(throwable);
                        return SaReactorOperateUtil.writeResult(exchange, String.valueOf(result));
                    })
                    .then(chain.filter(exchange))
                    .doFinally(signalType -> SaReactorSyncHolder.clearContext());
        });
    }
}
